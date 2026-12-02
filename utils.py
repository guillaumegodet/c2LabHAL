import os
import time
from io import BytesIO
from concurrent.futures import ThreadPoolExecutor, as_completed
from difflib import SequenceMatcher, get_close_matches

import pandas as pd
import regex as re
import requests
import streamlit as st
import unicodedata
from lxml import etree
from requests.adapters import HTTPAdapter
from tqdm import tqdm
from unidecode import unidecode
from urllib3.util.retry import Retry

try:
    # Optionnel : sert uniquement de pré-filtre rapide (en C) pour la comparaison floue
    # des titres. Sans rapidfuzz, le résultat est identique, simplement plus lent.
    from rapidfuzz import fuzz as _rf_fuzz, process as _rf_process
except Exception:  # pragma: no cover
    _rf_fuzz = None
    _rf_process = None

# --- Constantes Partagées ---
HAL_API_ENDPOINT = "https://api.archives-ouvertes.fr/search/"
# Ajout de uri_s pour récupérer l'URL directe de la notice HAL
HAL_FIELDS_TO_FETCH = "docid,doiId_s,title_s,submitType_s,linkExtUrl_s,linkExtId_s,uri_s"
DEFAULT_START_YEAR = 2018
DEFAULT_END_YEAR = '*'

CONTACT_EMAIL = "hal.dbm@listes.u-paris.fr"
USER_AGENT = "c2LabHAL/2.0 (https://github.com/GuillaumeGodet/c2labhal)"

OPENALEX_API_URL = "https://api.openalex.org/works"
OPENALEX_KEY_URL = "https://openalex.org/settings/api-key"
# Seuls ces champs sont utilisés par les applications : les demander explicitement divise
# par ~10 le poids des réponses OpenAlex (une notice complète pèse plusieurs dizaines de ko).
OPENALEX_SELECT = "id,doi,title,publication_date,primary_location"
# Sans clé API, OpenAlex n'autorise que la pagination "page=N", limitée aux 10 000 premiers résultats.
OPENALEX_KEYLESS_MAX_RESULTS = 10000

EUTILS_BASE_URL = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/"
PUBMED_EFETCH_BATCH = 200

SOLR_ESCAPE_RULES = {
    '+': r'\+', '-': r'\-', '&': r'\&', '|': r'\|', '!': r'\!', '(': r'\(',
    ')': r'\)', '{': r'\{', '}': r'\}', '[': r'\[', ']': r'\]', '^': r'\^',
    '~': r'\~', '*': r'\*', '?': r'\?', ':': r'\:', '"': r'\"'
}


# --- Session HTTP partagée ---

def _build_http_session():
    """
    Une seule session pour toute l'application : les connexions TLS sont réutilisées
    (keep-alive) au lieu d'être rouvertes à chacune des milliers de requêtes HAL /
    Unpaywall / oa.works / Crossref, et les erreurs serveur passagères (5xx, coupures)
    sont retentées automatiquement avec un délai croissant.
    Les 429 ne sont volontairement pas retentés ici : chaque API a sa propre logique
    (un 429 "budget quotidien épuisé" d'OpenAlex ne doit pas faire attendre des heures).
    """
    session = requests.Session()
    retry = Retry(
        total=3, connect=3, read=2, status=3, backoff_factor=0.6,
        status_forcelist=(500, 502, 503, 504),
        allowed_methods=frozenset(["GET", "POST"]),
        raise_on_status=False,
    )
    adapter = HTTPAdapter(pool_connections=16, pool_maxsize=32, max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update({"User-Agent": USER_AGENT})
    return session


HTTP = _build_http_session()


# --- Fonctions Utilitaires ---

def _display_long_warning(base_message, item_identifier, item_value, exception_details, max_len=70):
    """
    Helper function to display a potentially long warning message with an expander.
    """
    full_error_message = f"{base_message} pour {item_identifier} '{item_value}': {exception_details}"
    item_value_str = str(item_value)

    if len(item_value_str) > max_len:
        short_item_value = item_value_str[:max_len-3] + "..."
        st.warning(f"{base_message} pour {item_identifier} '{short_item_value}' (détails ci-dessous).")
        with st.expander("Voir les détails de l'erreur"):
            st.error(full_error_message)
    else:
        st.warning(full_error_message)


def _report_errors(label, errors, max_shown=20):
    """
    Affiche en une seule fois (depuis le thread principal) les erreurs collectées par les
    threads de travail : un appel st.warning() émis depuis un thread secondaire est perdu
    par Streamlit, et des centaines d'avertissements individuels noient l'interface.
    """
    if not errors:
        return
    st.warning(f"{label} : {len(errors)} erreur(s) — les lignes concernées ont été traitées comme non trouvées.")
    with st.expander("Voir le détail des erreurs"):
        for err in errors[:max_shown]:
            st.text(str(err))
        if len(errors) > max_shown:
            st.text(f"... et {len(errors) - max_shown} autre(s).")


def get_secret(name):
    try:
        return st.secrets.get(name)
    except Exception:
        return None


def _is_blank(value):
    if value is None:
        return True
    try:
        if pd.isna(value):
            return True
    except (TypeError, ValueError):
        pass
    return not str(value).strip()


# --- Scopus ---

def get_scopus_data(api_key, query, max_items=10000):
    url = 'https://api.elsevier.com/content/search/scopus'
    headers = {'Accept': 'application/json', 'X-ELS-APIKey': api_key}
    # 200 résultats par page (maximum de la vue STANDARD) au lieu de 25 : 8 fois moins de
    # requêtes. Si la clé n'y a pas droit (400), on retombe sur 25.
    items_per_query = 200
    found_items_num = -1
    start_item = 0
    results_json = []

    while len(results_json) < max_items:
        if found_items_num != -1 and start_item >= found_items_num:
            break

        try:
            resp = HTTP.get(
                url, headers=headers,
                params={'query': query, 'count': items_per_query, 'start': start_item},
                timeout=30
            )
            if resp.status_code == 400 and items_per_query > 25 and start_item == 0:
                items_per_query = 25
                continue
            if resp.status_code == 429:
                st.error("Scopus : quota de la clé API épuisé (429). Les résultats Scopus sont incomplets.")
                return results_json[:max_items]
            resp.raise_for_status()
            data = resp.json()
        except (requests.exceptions.RequestException, ValueError) as e:
            st.error(f"Erreur lors de la requête Scopus (start_item: {start_item}): {e}")
            return results_json[:max_items]

        search_results = data.get('search-results', {})

        if found_items_num == -1:
            try:
                found_items_num = int(search_results.get('opensearch:totalResults', 0))
            except (ValueError, TypeError):
                st.error("Réponse inattendue de Scopus (totalResults non trouvé ou invalide).")
                return []
            if found_items_num == 0:
                st.info("Aucun résultat trouvé sur Scopus pour cette requête.")
                return []
            if found_items_num > max_items:
                st.warning(f"Scopus : {found_items_num} résultats, seuls les {max_items} premiers sont récupérés.")

        entries = search_results.get('entry')
        if not entries:
            if start_item < found_items_num:
                st.warning(f"Scopus: {found_items_num} résultats attendus, mais 'entry' est vide à start_item {start_item}. Arrêt.")
            break

        results_json.extend(entries)
        # On avance du nombre de résultats réellement reçus : reste correct même si
        # l'API plafonne silencieusement la taille de page.
        start_item += len(entries)

    return results_json[:max_items]


# --- OpenAlex ---

def _openalex_error_text(resp):
    try:
        payload = resp.json()
        return str(payload.get('message') or payload.get('error') or '')[:300]
    except ValueError:
        return resp.text[:300]


def get_openalex_data(query, max_items=10000, api_key=None, select=OPENALEX_SELECT):
    """
    Récupère les notices OpenAlex correspondant au filtre `query`.

    - Avec une clé API : pagination par curseur (pas de limite de profondeur), budget
      quotidien propre à la clé.
    - Sans clé : OpenAlex refuse désormais la pagination par curseur au-delà de la première
      page (401 "API key required for cursor paging"). On utilise donc la pagination
      "page=N", limitée aux 10 000 premiers résultats et à un petit budget quotidien partagé
      par toutes les personnes sortant par la même adresse IP (donc vite épuisé sur un
      hébergement mutualisé comme Streamlit Cloud).
    - Si la clé est refusée ou épuisée, on bascule automatiquement sur le mode sans clé.
    """
    api_key = (api_key or '').strip() or None
    use_key = bool(api_key)
    per_page = 200
    max_tries = 5

    results_json = []
    cursor = "*"
    page = 1
    total_count = None
    truncated_by_api = False

    def _restart():
        nonlocal results_json, cursor, page
        results_json, cursor, page = [], "*", 1

    while len(results_json) < max_items:
        params = {'filter': query, 'per-page': per_page}
        if select:
            params['select'] = select
        if use_key:
            params['api_key'] = api_key
            params['cursor'] = cursor
        else:
            if page * per_page > OPENALEX_KEYLESS_MAX_RESULTS:
                truncated_by_api = True
                break
            params['mailto'] = CONTACT_EMAIL
            params['page'] = page

        data = None
        restart = False
        current_try = 0
        while current_try < max_tries:
            current_try += 1
            try:
                resp = HTTP.get(OPENALEX_API_URL, params=params, timeout=45)
            except requests.exceptions.RequestException as e:
                # On n'affiche jamais l'exception brute : son message contient l'URL, donc la clé API.
                st.warning(f"Erreur réseau OpenAlex ({type(e).__name__}), tentative {current_try}/{max_tries}...")
                time.sleep(min(2 ** current_try, 30))
                continue

            status = resp.status_code
            if status == 200:
                try:
                    data = resp.json()
                except ValueError:
                    st.warning(f"Réponse OpenAlex illisible, tentative {current_try}/{max_tries}...")
                    time.sleep(min(2 ** current_try, 30))
                    continue
                break

            if status == 429:
                retry_after_raw = resp.headers.get('Retry-After', '')
                try:
                    retry_after = float(retry_after_raw)
                except ValueError:
                    retry_after = None
                if retry_after is not None and retry_after > 60:
                    # Ce n'est pas la limite par seconde mais le budget quotidien qui est épuisé.
                    if use_key:
                        st.warning("OpenAlex : le budget quotidien de la clé API est épuisé. Nouvel essai sans clé (10 000 résultats maximum)...")
                        use_key = False
                        restart = True
                    else:
                        st.error(
                            "OpenAlex : le quota quotidien gratuit sans clé API est épuisé (il est partagé par tous les "
                            f"utilisateurs de ce serveur). Créez une clé gratuite sur {OPENALEX_KEY_URL} et saisissez-la "
                            "dans le champ « Clé API OpenAlex », ou réessayez demain."
                        )
                    break
                wait_s = retry_after if retry_after is not None else min(2 ** current_try, 30)
                time.sleep(max(wait_s, 1))
                continue

            if status in (401, 403) and use_key:
                st.warning(
                    f"OpenAlex a refusé la clé API fournie ({status} : {_openalex_error_text(resp)}). "
                    "Nouvel essai sans clé (10 000 résultats maximum)..."
                )
                use_key = False
                restart = True
                break

            if status == 400 and per_page > 100:
                # Taille de page refusée : on repart avec le maximum documenté (100).
                per_page = 100
                restart = True
                break

            if status >= 500:
                time.sleep(min(2 ** current_try, 30))
                continue

            st.error(f"Requête OpenAlex refusée ({status}) : {_openalex_error_text(resp)}")
            break

        if restart:
            _restart()
            continue
        if data is None:
            if current_try >= max_tries:
                st.error(f"Échec de la récupération des données OpenAlex après {max_tries} tentatives.")
            if results_json:
                st.warning(f"OpenAlex : récupération interrompue, seules {len(results_json)} publications ont pu être obtenues.")
            break

        meta = data.get('meta', {}) or {}
        if total_count is None:
            total_count = meta.get('count')
        page_results = data.get('results') or []
        results_json.extend(page_results)

        if use_key:
            cursor = meta.get('next_cursor')
            if not cursor or not page_results:
                break
        else:
            if not page_results or (total_count is not None and len(results_json) >= total_count):
                break
            page += 1

    if total_count and total_count > len(results_json):
        if truncated_by_api:
            st.warning(
                f"OpenAlex : {total_count} publications correspondent à la requête mais seules les "
                f"{len(results_json)} premières sont accessibles sans clé API. Saisissez une clé (gratuite : "
                f"{OPENALEX_KEY_URL}) pour tout récupérer."
            )
        elif len(results_json) >= max_items:
            st.warning(f"OpenAlex : {total_count} publications correspondent à la requête, seules les {max_items} premières sont récupérées.")

    return results_json[:max_items]


# --- PubMed ---

def _ncbi_api_key():
    return os.environ.get('NCBI_API_KEY') or get_secret("PUBMED_API_KEY")


def _eutils_post(endpoint, data, max_attempts=4, timeout=60):
    """POST vers les E-utilities NCBI, avec nouvelles tentatives sur 429 / erreurs passagères."""
    payload = dict(data)
    payload.update({'tool': 'c2LabHAL', 'email': CONTACT_EMAIL})
    api_key = _ncbi_api_key()
    if api_key:
        payload['api_key'] = api_key

    last_error = None
    for attempt in range(1, max_attempts + 1):
        try:
            resp = HTTP.post(EUTILS_BASE_URL + endpoint, data=payload, timeout=timeout)
            if resp.status_code == 200:
                return resp
            last_error = f"HTTP {resp.status_code}"
        except requests.exceptions.RequestException as e:
            last_error = type(e).__name__
        if attempt < max_attempts:
            time.sleep(min(1.5 * attempt, 6))
    raise RuntimeError(f"NCBI E-utilities ({endpoint}) : {last_error}")


def _pubmed_date(history_element):
    if history_element is None:
        return 'N/A'
    for date_el in history_element.iterfind('PubMedPubDate'):
        if date_el.get('PubStatus') == 'pubmed':
            try:
                year = int(date_el.findtext('Year'))
                month = int(date_el.findtext('Month') or 1)
                day = int(date_el.findtext('Day') or 1)
                return f"{year:04d}-{month:02d}-{day:02d}"
            except (TypeError, ValueError):
                return 'N/A'
    return 'N/A'


def _element_text(element):
    if element is None:
        return ''
    return re.sub(r'\s+', ' ', ''.join(element.itertext())).strip()


def _doi_from_id_list(id_list_element):
    if id_list_element is None:
        return None
    for id_el in id_list_element.iterfind('ArticleId'):
        if id_el.get('IdType') == 'doi' and id_el.text and id_el.text.strip():
            return id_el.text.strip()
    return None


def _parse_pubmed_xml(xml_bytes):
    """Extrait {pmid: notice} d'une réponse efetch (articles et chapitres d'ouvrages)."""
    records = {}
    root = etree.fromstring(xml_bytes)

    for article in root.iterfind('PubmedArticle'):
        pmid = (article.findtext('MedlineCitation/PMID') or '').strip()
        if not pmid:
            continue
        doi = _doi_from_id_list(article.find('PubmedData/ArticleIdList'))
        if not doi:
            for eloc in article.iterfind('MedlineCitation/Article/ELocationID'):
                if eloc.get('EIdType') == 'doi' and eloc.get('ValidYN', 'Y') != 'N' and eloc.text:
                    doi = eloc.text.strip()
                    break
        journal = (
            article.findtext('MedlineCitation/Article/Journal/ISOAbbreviation')
            or article.findtext('MedlineCitation/MedlineJournalInfo/MedlineTA')
            or article.findtext('MedlineCitation/Article/Journal/Title')
        )
        records[pmid] = {
            'Data source': 'pubmed',
            'Title': _element_text(article.find('MedlineCitation/Article/ArticleTitle')) or "N/A",
            'doi': doi or None,
            'id': pmid,
            'Source title': journal.strip() if journal else "N/A",
            'Date': _pubmed_date(article.find('PubmedData/History')),
        }

    for book in root.iterfind('PubmedBookArticle'):
        pmid = (book.findtext('BookDocument/PMID') or '').strip()
        if not pmid:
            continue
        title = _element_text(book.find('BookDocument/ArticleTitle')) or _element_text(book.find('BookDocument/Book/BookTitle'))
        records[pmid] = {
            'Data source': 'pubmed',
            'Title': title or "N/A",
            'doi': _doi_from_id_list(book.find('PubmedBookData/ArticleIdList')),
            'id': pmid,
            'Source title': _element_text(book.find('BookDocument/Book/BookTitle')) or "N/A",
            'Date': _pubmed_date(book.find('PubmedBookData/History')),
        }

    return records


def get_pubmed_data(query, max_items=10000):
    """
    Interroge PubMed directement via les E-utilities : une requête esearch pour la liste
    des PMID, puis efetch par lots de 200 notices. Auparavant (metapub), chaque notice
    demandait sa propre requête : 2 000 articles = 2 000 appels, contre 10 désormais.
    """
    try:
        resp = _eutils_post('esearch.fcgi', {
            'db': 'pubmed', 'term': query, 'retmode': 'json',
            'retmax': min(int(max_items), 9999),
        })
        search_result = resp.json().get('esearchresult', {})
        if search_result.get('ERROR'):
            raise RuntimeError(search_result['ERROR'])
        pmids = [str(p) for p in search_result.get('idlist', [])]
        total_found = int(search_result.get('count', len(pmids)) or 0)
    except Exception as e_query:
        st.error(f"Erreur lors de la requête PMIDs à PubMed: {e_query}")
        return []

    if not pmids:
        return []
    if total_found > len(pmids):
        st.warning(f"PubMed : {total_found} résultats, seuls les {len(pmids)} premiers sont récupérés.")

    batches = [pmids[i:i + PUBMED_EFETCH_BATCH] for i in range(0, len(pmids), PUBMED_EFETCH_BATCH)]

    def _fetch_batch(batch):
        try:
            resp_batch = _eutils_post('efetch.fcgi', {'db': 'pubmed', 'id': ','.join(batch), 'retmode': 'xml'})
            return _parse_pubmed_xml(resp_batch.content), None
        except Exception as e_batch:
            return {}, f"lot de {len(batch)} PMID à partir de {batch[0]} : {e_batch}"

    # NCBI limite le débit à 3 req/s sans clé API, 10 req/s avec une clé.
    max_workers = 4 if _ncbi_api_key() else 2
    records_by_pmid = {}
    errors = []
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        for records, error in tqdm(executor.map(_fetch_batch, batches), total=len(batches), desc="Récupération des articles PubMed"):
            records_by_pmid.update(records)
            if error:
                errors.append(error)

    _report_errors("PubMed", errors)

    data = []
    for pmid in pmids:
        record = records_by_pmid.get(pmid)
        if record is None:
            record = {
                'Data source': 'pubmed', 'Title': "Erreur de récupération", 'doi': None,
                'id': pmid, 'Source title': "N/A", 'Date': "N/A"
            }
        data.append(record)
    return data

def convert_to_dataframe(data, source_name):
    if not data: 
        return pd.DataFrame() 
    df = pd.DataFrame(data)
    df['Data source'] = source_name 
    return df

def clean_doi(doi_value):
    if isinstance(doi_value, str):
        doi_value = doi_value.strip() 
        if doi_value.startswith('https://doi.org/'):
            return doi_value[len('https://doi.org/'):]
    return doi_value


def escapedSeq(term_char_list):
    for char in term_char_list:
        yield SOLR_ESCAPE_RULES.get(char, char)

def escapeSolrArg(term_to_escape):
    if not isinstance(term_to_escape, str):
        return "" 
    term_escaped = term_to_escape.replace('\\', r'\\')
    return "".join(list(escapedSeq(term_escaped)))


def normalise(text_to_normalise):
    if not isinstance(text_to_normalise, str):
        return "" 
    text_unaccented = unidecode(text_to_normalise)
    text_alphanum_spaces = re.sub(r'[^\w\s]', ' ', text_unaccented)
    text_normalised = re.sub(r'\s+', ' ', text_alphanum_spaces).lower().strip()
    return text_normalised

def compare_inex(norm_title1, norm_title2, threshold_strict=0.9, threshold_short=0.85, short_len_def=20):
    if not norm_title1 or not norm_title2: 
        return False
    
    shorter_len = min(len(norm_title1), len(norm_title2))
    current_threshold = threshold_strict if shorter_len > short_len_def else threshold_short
        
    matches = get_close_matches(norm_title1, [norm_title2], n=1, cutoff=current_threshold)
    return bool(matches)


def _build_hal_lookup(collection_df):
    """
    Pré-calcule, en un seul passage sur la collection HAL, les structures de recherche
    (dict DOI->notice, dict titre exact->notice, liste des titres normalisés) utilisées
    par statut_doi/statut_titre. Sans ça, ces fonctions reconstruisaient un set/une
    recherche O(n) sur toute la collection à CHAQUE ligne comparée, ce qui dominait le
    temps d'exécution de check_df sur de grosses collections.
    """
    lookup = {'doi_index': {}, 'title_index': {}, 'norm_title_list': []}
    if collection_df is None or collection_df.empty:
        return lookup

    has_doi_col = 'DOIs' in collection_df.columns
    has_title_col = 'Titres' in collection_df.columns
    has_nti_col = 'nti' in collection_df.columns

    for record in collection_df.to_dict('records'):
        row_info = {
            'Titres': record.get('Titres', ''),
            'Hal_ids': record.get('Hal_ids', ''),
            'Types de dépôts': record.get('Types de dépôts', ''),
            'HAL Link': record.get('HAL Link', ''),
            'HAL Ext ID': record.get('HAL Ext ID', ''),
            'HAL_URI': record.get('HAL_URI', ''),
        }

        if has_doi_col:
            doi_val = record.get('DOIs')
            if isinstance(doi_val, str):
                doi_key = doi_val.lower().strip()
                if doi_key and doi_key not in lookup['doi_index']:
                    lookup['doi_index'][doi_key] = row_info

        if has_title_col:
            title_val = record.get('Titres')
            if isinstance(title_val, str) and title_val not in lookup['title_index']:
                lookup['title_index'][title_val] = row_info

        if has_nti_col:
            lookup['norm_title_list'].append((record.get('nti', ''), row_info))

    return lookup


def ex_in_coll(original_title_to_check, hal_lookup):
    row = hal_lookup['title_index'].get(original_title_to_check)
    if row:
        return [
            "Titre trouvé dans la collection : probablement déjà présent",
            original_title_to_check,
            row.get('Hal_ids', ''),
            row.get('Types de dépôts', ''),
            row.get('HAL Link', ''),
            row.get('HAL Ext ID', ''),
            row.get('HAL_URI', '')
        ]
    return False

def _hal_row_result(status, row):
    return [
        status,
        row.get('Titres', ''),
        row.get('Hal_ids', ''),
        row.get('Types de dépôts', ''),
        row.get('HAL Link', ''),
        row.get('HAL Ext ID', ''),
        row.get('HAL_URI', '')
    ]


def _hal_doc_result(status, doc):
    titles = doc.get('title_s') or [""]
    if not isinstance(titles, list):
        titles = [str(titles)]
    return [
        status,
        titles[0],
        doc.get('docid', ''),
        doc.get('submitType_s', ''),
        doc.get('linkExtUrl_s', ''),
        doc.get('linkExtId_s', ''),
        doc.get('uri_s', '')
    ]


def _title_cutoff(len_a, len_b, threshold_strict=0.9, threshold_short=0.85, short_len_def=20):
    return threshold_strict if min(len_a, len_b) > short_len_def else threshold_short


class _TitleMatcher:
    """
    Recherche d'un titre approchant dans la collection HAL, avec exactement le même critère
    que compare_inex (ratio difflib >= 0,9, ou 0,85 pour les titres courts) mais sans
    comparer chaque publication à chaque notice de la collection en Python pur :

    1. un titre normalisé identique est trouvé directement dans un dictionnaire ;
    2. rapidfuzz (en C) élimine les notices qui ne peuvent pas atteindre le seuil : son
       ratio "Indel" est toujours supérieur ou égal à celui de difflib, c'est donc un
       pré-filtre sans perte ;
    3. difflib ne tranche que sur les quelques candidats restants.
    """

    def __init__(self, norm_title_entries):
        self.entries = norm_title_entries
        self.titles = [str(nti or '') for nti, _ in norm_title_entries]
        self.exact = {}
        for nti, row in norm_title_entries:
            if nti and nti not in self.exact:
                self.exact[nti] = row

    def _candidate_indices(self, norm_title):
        if _rf_process is not None:
            hits = _rf_process.extract(
                norm_title, self.titles, scorer=_rf_fuzz.ratio,
                score_cutoff=84.5, limit=None
            )
            return sorted(hit[2] for hit in hits)
        # Sans rapidfuzz : pré-filtre sur la longueur (borne supérieure du ratio difflib).
        len_q = len(norm_title)
        indices = []
        for idx, title in enumerate(self.titles):
            len_t = len(title)
            if len_t and 2.0 * min(len_q, len_t) / (len_q + len_t) >= 0.85:
                indices.append(idx)
        return indices

    def find(self, norm_title):
        if not norm_title or not self.entries:
            return None
        row = self.exact.get(norm_title)
        if row is not None:
            return row

        matcher = SequenceMatcher()
        matcher.set_seq2(norm_title)
        len_q = len(norm_title)
        for idx in self._candidate_indices(norm_title):
            title = self.titles[idx]
            if not title:
                continue
            cutoff = _title_cutoff(len_q, len(title))
            matcher.set_seq1(title)
            if matcher.real_quick_ratio() >= cutoff and matcher.quick_ratio() >= cutoff and matcher.ratio() >= cutoff:
                return self.entries[idx][1]
        return None


def _get_title_matcher(hal_lookup):
    matcher = hal_lookup.get('_title_matcher')
    if matcher is None:
        matcher = _TitleMatcher(hal_lookup.get('norm_title_list', []))
        hal_lookup['_title_matcher'] = matcher
    return matcher


def inex_in_coll(normalised_title_to_check, original_title, hal_lookup):
    row = _get_title_matcher(hal_lookup).find(normalised_title_to_check)
    if row is not None:
        return _hal_row_result("Titre approchant trouvé dans la collection : à vérifier", row)
    return False


def _hal_search(query, rows=1, timeout=20):
    resp = HTTP.get(
        HAL_API_ENDPOINT,
        params={'q': query, 'rows': rows, 'fl': HAL_FIELDS_TO_FETCH, 'wt': 'json'},
        timeout=timeout
    )
    resp.raise_for_status()
    return resp.json().get('response', {}).get('docs', []) or []


def _in_hal_raw(original_title_to_check):
    """
    Recherche d'un titre dans tout HAL. Renvoie (résultat, erreur).
    Une seule requête au lieu de deux : les recherches "exacte" et "approchante"
    envoyaient en réalité la même requête Solr, seule la comparaison du titre renvoyé diffère.
    """
    default_return = ["Hors HAL", original_title_to_check, "", "", "", "", ""]
    try:
        docs = _hal_search(f'title_t:({escapeSolrArg(original_title_to_check)})', rows=1)
    except (requests.exceptions.RequestException, ValueError, KeyError) as e:
        return default_return, f"titre '{str(original_title_to_check)[:80]}' : {type(e).__name__}: {e}"

    if docs:
        doc = docs[0]
        hal_titles = doc.get('title_s') or []
        if not isinstance(hal_titles, list):
            hal_titles = [str(hal_titles)]
        if any(original_title_to_check == hal_title for hal_title in hal_titles):
            return _hal_doc_result("Titre trouvé dans HAL mais hors de la collection : affiliation probablement à corriger", doc), None
        title_orig_norm = normalise(original_title_to_check)
        if any(compare_inex(title_orig_norm, normalise(hal_title)) for hal_title in hal_titles):
            return _hal_doc_result("Titre approchant trouvé dans HAL mais hors de la collection : vérifier les affiliations", doc), None

    return default_return, None


def in_hal(title_solr_escaped_exact, original_title_to_check):
    result, error = _in_hal_raw(original_title_to_check)
    if error:
        st.warning(f"Erreur de requête à l'API HAL pour le {error}")
    return result


def _title_for_normalisation(original_title):
    """Retire une éventuelle traduction entre crochets en fin de titre (« Titre [Title] »)."""
    try:
        if original_title.endswith("]") and '[' in original_title:
            match_bracket = re.match(r"(.*)\[", original_title)
            if match_bracket:
                part_before_bracket = match_bracket.group(1).strip()
                if part_before_bracket:
                    return part_before_bracket
    except Exception:
        pass
    return original_title


def _statut_titre_local(original_title, hal_lookup):
    """Recherche du titre dans la collection uniquement (aucun appel réseau)."""
    res_ex_coll = ex_in_coll(original_title, hal_lookup)
    if res_ex_coll:
        return res_ex_coll
    title_normalised = normalise(_title_for_normalisation(original_title))
    return inex_in_coll(title_normalised, original_title, hal_lookup)


def statut_titre(title_to_check, hal_lookup):
    if not isinstance(title_to_check, str) or not title_to_check.strip():
        return ["Titre invalide", "", "", "", "", "", ""]
    res_local = _statut_titre_local(title_to_check, hal_lookup)
    if res_local:
        return res_local
    return in_hal(escapeSolrArg(title_to_check), title_to_check)


def _doi_key(doi_value):
    return str(doi_value).lower().strip()


def _hal_find_dois(doi_keys, chunk_size=40, max_workers=4):
    """
    Cherche une liste de DOI dans tout HAL par lots (« doiId_s:("a" OR "b" ...) ») :
    40 DOI par requête au lieu d'une requête par DOI.
    Renvoie ({doi: notice HAL}, [erreurs]).
    """
    found = {}
    errors = []
    doi_keys = [d for d in doi_keys if d]
    if not doi_keys:
        return found, errors

    def _query_value(doi_key):
        return escapeSolrArg(doi_key.replace("https://doi.org/", ""))

    def _fetch_chunk(chunk):
        chunk_found = {}
        chunk_errors = []
        wanted = {d.replace("https://doi.org/", ""): d for d in chunk}
        try:
            query = 'doiId_s:(' + ' OR '.join(f'"{_query_value(d)}"' for d in chunk) + ')'
            docs = _hal_search(query, rows=len(chunk) * 5, timeout=30)
            for doc in docs:
                original_key = wanted.get(str(doc.get('doiId_s', '')).lower().strip())
                if original_key and original_key not in chunk_found:
                    chunk_found[original_key] = doc
        except (requests.exceptions.RequestException, ValueError, KeyError):
            # Lot refusé (DOI mal formé, coupure...) : on reprend ce lot DOI par DOI.
            for doi_key in chunk:
                try:
                    docs = _hal_search(f'doiId_s:"{_query_value(doi_key)}"', rows=1, timeout=15)
                    if docs:
                        chunk_found[doi_key] = docs[0]
                except (requests.exceptions.RequestException, ValueError, KeyError) as e:
                    chunk_errors.append(f"DOI '{doi_key}' : {type(e).__name__}: {e}")
        return chunk_found, chunk_errors

    chunks = [doi_keys[i:i + chunk_size] for i in range(0, len(doi_keys), chunk_size)]
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        for chunk_found, chunk_errors in executor.map(_fetch_chunk, chunks):
            found.update(chunk_found)
            errors.extend(chunk_errors)
    return found, errors


def statut_doi(doi_to_check, hal_lookup):
    default_return_doi = ["Pas de DOI valide", "", "", "", "", "", ""]
    if _is_blank(doi_to_check):
        return default_return_doi

    doi_cleaned_lower = _doi_key(doi_to_check)
    row = hal_lookup['doi_index'].get(doi_cleaned_lower)
    if row:
        return _hal_row_result("Dans la collection", row)

    found, errors = _hal_find_dois([doi_cleaned_lower])
    for error in errors:
        st.warning(f"Erreur de requête à l'API HAL pour le {error}")
    if doi_cleaned_lower in found:
        return _hal_doc_result("Dans HAL mais hors de la collection", found[doi_cleaned_lower])
    return default_return_doi


def _parallel_map_unique(func, values, max_workers, desc):
    """
    Applique `func` une seule fois par valeur distincte (en parallèle) et renvoie la liste
    des résultats dans l'ordre de `values`.
    """
    unique_values = list(dict.fromkeys(values))
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        unique_results = list(tqdm(executor.map(func, unique_values), total=len(unique_values), desc=desc))
    result_by_value = dict(zip(unique_values, unique_results))
    return [result_by_value[value] for value in values]


def query_upw(doi_value):
    if _is_blank(doi_value):
        return {"Statut Unpaywall": "DOI manquant", "doi_interroge": str(doi_value)}

    doi_cleaned = str(doi_value).strip()

    try:
        req = HTTP.get(f"https://api.unpaywall.org/v2/{doi_cleaned}", params={'email': CONTACT_EMAIL}, timeout=15)
        req.raise_for_status()
        res = req.json()
    except requests.exceptions.Timeout:
        return {"Statut Unpaywall": "timeout Unpaywall", "doi_interroge": doi_cleaned}
    except requests.exceptions.HTTPError as e:
        if e.response.status_code == 404:
            return {"Statut Unpaywall": "non trouvé dans Unpaywall", "doi_interroge": doi_cleaned}
        return {"Statut Unpaywall": f"erreur HTTP Unpaywall ({e.response.status_code})", "doi_interroge": doi_cleaned}
    except requests.exceptions.RequestException as e:
        return {"Statut Unpaywall": f"erreur requête Unpaywall: {type(e).__name__}", "doi_interroge": doi_cleaned}
    except ValueError:
        return {"Statut Unpaywall": "erreur JSON Unpaywall", "doi_interroge": doi_cleaned}

    if res.get("message") and "isn't in Unpaywall" in res.get("message", "").lower():
        return {"Statut Unpaywall": "non trouvé dans Unpaywall (message API)", "doi_interroge": doi_cleaned}

    upw_info = {
        "Statut Unpaywall": "closed" if not res.get("is_oa") else "open",
        "oa_status": res.get("oa_status", ""),
        "oa_publisher_license": "",
        "oa_publisher_link": "",
        "oa_repo_link": "",
        "publisher": res.get("publisher", ""),
        "doi_interroge": doi_cleaned
    }

    best_oa_loc = res.get("best_oa_location")
    if best_oa_loc:
        host_type = best_oa_loc.get("host_type", "")
        license_val = best_oa_loc.get("license")
        url_pdf = best_oa_loc.get("url_for_pdf")
        url_landing = best_oa_loc.get("url")

        if host_type == "publisher":
            upw_info["oa_publisher_license"] = license_val if license_val else ""
            upw_info["oa_publisher_link"] = url_pdf or url_landing or ""
        elif host_type == "repository":
            upw_info["oa_repo_link"] = str(url_pdf or url_landing or "")

    return upw_info


def enrich_w_upw_parallel(input_df):
    upw_cols = ["Statut Unpaywall", "oa_status", "oa_publisher_license", "oa_publisher_link", "oa_repo_link", "publisher", "doi_interroge"]
    if input_df.empty or 'doi' not in input_df.columns:
        st.warning("DataFrame vide ou colonne 'doi' manquante pour l'enrichissement Unpaywall.")
        for col in upw_cols:
            if col not in input_df.columns:
                input_df[col] = pd.NA
        return input_df

    df_copy = input_df.copy()
    df_copy.reset_index(drop=True, inplace=True)

    dois_to_query = [str(d).strip() for d in df_copy['doi'].fillna("").tolist()]
    results = _parallel_map_unique(query_upw, dois_to_query, max_workers=10, desc="Enrichissement Unpaywall")

    if results:
        upw_results_df = pd.DataFrame(results)
        for col in upw_results_df.columns:
            df_copy[col] = upw_results_df[col].values
    for col in upw_cols:
        if col not in df_copy.columns:
            df_copy[col] = pd.NA

    return df_copy


def add_permissions(row_series_data):
    doi_val = row_series_data.get('doi')
    if _is_blank(doi_val):
        return "DOI manquant pour permissions"

    doi_cleaned_for_api = str(doi_val).strip()
    permissions_api_url = f"https://bg.api.oa.works/permissions/{doi_cleaned_for_api}"
    try:
        req = HTTP.get(permissions_api_url, timeout=15)
        req.raise_for_status()
        res_json = req.json()

        best_permission_info = res_json.get("best_permission")
        if not best_permission_info:
            return "Aucune permission trouvée (oa.works)"

    except requests.exceptions.Timeout:
        return f"Timeout permissions (oa.works) pour DOI {doi_cleaned_for_api}"
    except requests.exceptions.HTTPError as e:
        status_code = e.response.status_code if hasattr(e, 'response') and e.response is not None else 'N/A'
        if status_code == 404:
            return f"Permissions non trouvées (404 oa.works) pour DOI {doi_cleaned_for_api}"
        elif status_code == 501:
            return f"Permissions API non applicable pour ce type de document (501 oa.works) pour DOI {doi_cleaned_for_api}"
        else:
            return f"Erreur HTTP {status_code} permissions (oa.works) pour DOI {doi_cleaned_for_api}: {str(e)}"
    except requests.exceptions.RequestException as e:
        return f"Erreur requête permissions (oa.works) pour DOI {doi_cleaned_for_api}: {type(e).__name__}"
    except ValueError:
        return f"Erreur JSON permissions (oa.works) pour DOI {doi_cleaned_for_api}"

    locations_allowed = best_permission_info.get("locations", [])
    if not any("repository" in str(loc).lower() for loc in locations_allowed):
        return "Dépôt en archive non listé dans les permissions (oa.works)"

    version_allowed = best_permission_info.get("version", "Version inconnue")
    licence_info = best_permission_info.get("licence", "Licence inconnue")
    embargo_months_val = best_permission_info.get("embargo_months")

    embargo_display_str = "Pas d'embargo spécifié"
    if isinstance(embargo_months_val, int):
        if embargo_months_val == 0:
            embargo_display_str = "Pas d'embargo"
        elif embargo_months_val > 0:
            embargo_display_str = f"{embargo_months_val} mois d'embargo"

    if str(version_allowed).lower() in ["publishedversion", "acceptedversion"]:
        return f"Version autorisée (oa.works): {version_allowed} ; Licence: {licence_info} ; Embargo: {embargo_display_str}"

    return f"Info permission (oa.works): {version_allowed} ; {licence_info} ; {embargo_display_str}"


HAL_STATUSES_IN_COLLECTION = (
    "Dans la collection",
    "Titre trouvé dans la collection : probablement déjà présent",
)
PERMISSION_SKIPPED_LABEL = "Non interrogé : texte intégral déjà déposé dans HAL"


def add_permissions_parallel(input_df, skip_if_fulltext_in_hal=True):
    """
    Ajoute la colonne 'deposit_condition' (oa.works).
    Les publications déjà déposées avec fichier dans la collection ne sont pas interrogées :
    leur condition de dépôt n'est jamais utilisée par deduce_todo, et ce sont souvent la
    majorité des lignes.
    """
    if input_df.empty or 'doi' not in input_df.columns:
        st.warning("DataFrame vide ou colonne 'doi' manquante pour l'ajout des permissions.")
        if 'deposit_condition' not in input_df.columns and not input_df.empty:
            input_df['deposit_condition'] = pd.NA
        return input_df

    df_copy = input_df.copy()
    dois = df_copy['doi'].tolist()
    results = [None] * len(dois)

    if skip_if_fulltext_in_hal and {'Statut_HAL', 'type_dépôt_si_trouvé'} <= set(df_copy.columns):
        statuses = df_copy['Statut_HAL'].tolist()
        deposit_types = df_copy['type_dépôt_si_trouvé'].tolist()
        for i, (status, deposit_type) in enumerate(zip(statuses, deposit_types)):
            if str(status).strip() in HAL_STATUSES_IN_COLLECTION and str(deposit_type).strip().lower() == "file":
                results[i] = PERMISSION_SKIPPED_LABEL

    to_query_idx = [i for i, res in enumerate(results) if res is None]
    doi_values = ["" if _is_blank(dois[i]) else str(dois[i]).strip() for i in to_query_idx]
    fetched = _parallel_map_unique(
        lambda doi: add_permissions({'doi': doi}), doi_values,
        max_workers=10, desc="Ajout des permissions de dépôt"
    )
    for i, value in zip(to_query_idx, fetched):
        results[i] = value

    df_copy['deposit_condition'] = results
    return df_copy


def deduce_todo(row_data):
    doi_val = row_data.get("doi") 
    has_doi = pd.notna(doi_val) and str(doi_val).strip() != ""

    statut_hal_val = str(row_data.get("Statut_HAL", "")).strip()
    type_depot_hal_val = str(row_data.get("type_dépôt_si_trouvé", "")).strip().lower()
    id_hal_val = str(row_data.get("identifiant_hal_si_trouvé", "")).strip()
    hal_uri_val = str(row_data.get("HAL_URI", "")).strip() 

    statut_upw_val = str(row_data.get("Statut Unpaywall", "")).strip().lower()
    oa_repo_link_val = str(row_data.get("oa_repo_link", "") or "").strip()
    oa_publisher_link_val = str(row_data.get("oa_publisher_link", "") or "").strip()
    deposit_condition_val = str(row_data.get("deposit_condition", "")).lower()

    is_hal_ok_with_file = (statut_hal_val == "Dans la collection" and type_depot_hal_val == "file") or \
                          (statut_hal_val == "Titre trouvé dans la collection : probablement déjà présent" and type_depot_hal_val == "file")
    
    needs_hal_creation = (statut_hal_val in ["Hors HAL", "Titre incorrect, probablement absent de HAL"] and not id_hal_val) or \
                         (statut_hal_val == "Pas de DOI valide" and not id_hal_val)

    is_in_collection_as_notice = (
        (statut_hal_val == "Dans la collection" or \
         statut_hal_val == "Titre trouvé dans la collection : probablement déjà présent") and \
        type_depot_hal_val == "notice" and \
        id_hal_val
    )
    
    needs_affiliation_check = statut_hal_val in [
        "Dans HAL mais hors de la collection",
        "Titre trouvé dans HAL mais hors de la collection : affiliation probablement à corriger",
        "Titre approchant trouvé dans HAL mais hors de la collection : vérifier les affiliations"
    ]

    can_deposit_published_oaw = "version autorisée (oa.works): publishedversion" in deposit_condition_val
    can_deposit_accepted_oaw = "version autorisée (oa.works): acceptedversion" in deposit_condition_val

    action_parts = []
    primary_hal_action_taken = False 
    notice_link_text = hal_uri_val if hal_uri_val else (f"https://hal.science/{id_hal_val}" if id_hal_val else id_hal_val)

    if is_hal_ok_with_file:
        base_message = "✅ Dépôt HAL OK (avec fichier)."
        if "probablement déjà déposé" in statut_hal_val:
            base_message = "✅ Titre probablement déjà déposé dans la collection (avec fichier)."
        action_parts.append(base_message)
        if needs_affiliation_check: 
            affiliation_text = "🏷️ Affiliation à vérifier dans HAL"
            if hal_uri_val: affiliation_text += f" : {hal_uri_val}"
            elif id_hal_val: affiliation_text += f" : https://hal.science/{id_hal_val}"
            action_parts.append(affiliation_text)
        # Early exit if HAL is OK with file, no further Unpaywall/OA.works actions are needed for the "Action" column.
        final_actions_ok = []
        seen_ok = set()
        for part in action_parts:
            if part and part not in seen_ok:
                final_actions_ok.append(part)
                seen_ok.add(part)
        return " | ".join(final_actions_ok)

    if needs_hal_creation:
        primary_hal_action_taken = True
        if has_doi and can_deposit_published_oaw:
            action_parts.append("📥 Créer la notice et déposer la version éditeur dans HAL" + (f" (source: {oa_publisher_link_val})" if oa_publisher_link_val else "."))
        elif has_doi and can_deposit_accepted_oaw:
            action_parts.append("📥 Créer la notice et déposer la version postprint dans HAL.")
        else: 
            action_parts.append("📥 Créer la notice HAL.") # Simplified
            # If generic creation, add Unpaywall info if it provides an OA link not already covered
            # This part is now handled later if has_doi is true and not is_hal_ok_with_file

    elif is_in_collection_as_notice:
        primary_hal_action_taken = True
        base_text = f"📄 Notice HAL ({notice_link_text}) sans fichier."
        deposit_suggestion = ""
        if has_doi and can_deposit_published_oaw:
            deposit_suggestion = "Déposer la version éditeur" + (f" (source: {oa_publisher_link_val})" if oa_publisher_link_val else ".")
        elif has_doi and can_deposit_accepted_oaw:
            deposit_suggestion = "Déposer la version postprint."
        # If no specific deposit version, the base_text itself is the action.
        # The phrase "Vérifier possibilité d'ajout de fichier" is removed.
        action_parts.append(f"{base_text} {deposit_suggestion}".strip())


    elif statut_hal_val == "Titre approchant trouvé dans la collection : à vérifier":
        primary_hal_action_taken = True
        action_parts.append(f"🧐 Titre approchant dans la collection ({notice_link_text}).") # Removed "Vérifier si c'est une variante..."
        if type_depot_hal_val == "notice" and id_hal_val : # If this approaching title is a notice
            action_parts.append("Cette notice HAL est sans fichier.")
            deposit_suggestion_for_approaching = ""
            if has_doi and can_deposit_published_oaw:
                deposit_suggestion_for_approaching = "Si correspondance confirmée, déposer la version éditeur" + (f" (source: {oa_publisher_link_val})" if oa_publisher_link_val else ".")
            elif has_doi and can_deposit_accepted_oaw:
                deposit_suggestion_for_approaching = "Si correspondance confirmée, déposer la version postprint."
            # Removed "Option pour ce HAL ID: Vérifier possibilité d'ajout de fichier."
            if deposit_suggestion_for_approaching:
                action_parts.append(deposit_suggestion_for_approaching)


    if needs_affiliation_check:
        affiliation_text = "🏷️ Affiliation à vérifier dans HAL"
        if hal_uri_val: affiliation_text += f" : {hal_uri_val}"
        elif id_hal_val: affiliation_text += f" : https://hal.science/{id_hal_val}"
        
        is_affiliation_msg_present = any(affiliation_text_part in " | ".join(action_parts) for affiliation_text_part in ["Affiliation à vérifier", notice_link_text if notice_link_text != id_hal_val else ""])
        if not is_affiliation_msg_present:
            action_parts.append(affiliation_text)
        if not primary_hal_action_taken and not is_hal_ok_with_file : primary_hal_action_taken = True
            
    if not primary_hal_action_taken and not is_hal_ok_with_file:
        if statut_hal_val == "Titre invalide":
            action_parts.append("❌ Titre considéré invalide par le script. Vérifier/corriger le titre source.")
        # "Titre approchant..." without being a notice was handled above if it's the primary action.

    # --- Add complementary informational messages (Unpaywall, OA.works errors/infos) ---
    # Only if HAL is NOT OK with file AND a DOI exists for these services to be queried
    if not is_hal_ok_with_file and has_doi:
        is_specific_deposit_action_formed_using_oaw = can_deposit_published_oaw or can_deposit_accepted_oaw
        
        # Unpaywall info (if not used in a primary deposit action)
        if oa_repo_link_val and oa_repo_link_val not in " | ".join(action_parts):
            action_parts.append(f"🔗 OA via archive (Unpaywall): {oa_repo_link_val}.")
        
        if oa_publisher_link_val and not (primary_hal_action_taken and (can_deposit_published_oaw or can_deposit_accepted_oaw) and oa_publisher_link_val in " | ".join(action_parts)):
             if not any(oa_publisher_link_val in act for act in action_parts): # Avoid repeating if already part of a deposit suggestion
                 action_parts.append(f"🔗 Lien éditeur (Unpaywall): {oa_publisher_link_val}.")

        
        is_oa_path_identified_for_contact = is_specific_deposit_action_formed_using_oaw or \
                                oa_repo_link_val or \
                                oa_publisher_link_val or \
                                any(info_type in deposit_condition_val for info_type in ["501 oa.works", "404 oa.works"]) or \
                                any("déposer la version" in act for act in action_parts)

        if statut_upw_val == "closed" and not is_oa_path_identified_for_contact :
            action_parts.append("📧 Article fermé (Unpaywall) et pas de permission claire. Contacter auteur pour LRN/dépôt.")
            
    if not action_parts:
        return "🛠️ À vérifier manuellement (aucune action spécifique déduite)."

    final_actions = []
    seen = set()
    for part in action_parts:
        if part and part not in seen: 
            final_actions.append(part)
            seen.add(part)
    return " | ".join(final_actions)


def addCaclLinkFormula(pre_url_str, post_url_str, text_for_link):
    if post_url_str and text_for_link: 
        pre_url_cleaned = str(pre_url_str if pre_url_str else "").strip()
        post_url_cleaned = str(post_url_str).strip()
        text_cleaned = str(text_for_link).strip().replace('"', '""') 

        full_url = f"{pre_url_cleaned}{post_url_cleaned}"
        
        display_text_final = text_cleaned
        if len(text_cleaned) > 50: 
            display_text_final = text_cleaned[:47] + "..."
            
        return f'=HYPERLINK("{full_url}";"{display_text_final}")'
    return "" 


HAL_OUTPUT_COLUMNS = ['Statut_HAL', 'titre_HAL_si_trouvé', 'identifiant_hal_si_trouvé',
                      'type_dépôt_si_trouvé', 'HAL Link', 'HAL Ext ID', 'HAL_URI']


def check_df(input_df_to_check, hal_collection_df, progress_bar_st=None, progress_text_st=None):
    """
    Compare chaque publication à HAL. Mêmes statuts qu'auparavant, mais en quatre passes
    pour limiter les appels réseau :
      1. DOI présent dans la collection (dictionnaire, instantané) ;
      2. DOI restants cherchés dans tout HAL par lots de 40 ;
      3. titres cherchés dans la collection (exact puis approchant), sans réseau ;
      4. seuls les titres encore introuvables sont cherchés dans tout HAL (1 requête chacun, en parallèle).
    """
    if input_df_to_check.empty:
        st.info("Le DataFrame d'entrée pour check_df est vide. Aucune vérification HAL à effectuer.")
        for col_name in HAL_OUTPUT_COLUMNS:
            if col_name not in input_df_to_check.columns:
                input_df_to_check[col_name] = pd.NA
        return input_df_to_check

    df_to_process = input_df_to_check.copy()
    total_rows = len(df_to_process)

    def _set_progress(fraction):
        if progress_bar_st is not None:
            progress_bar_st.progress(max(0, min(100, int(fraction * 100))))

    hal_lookup = _build_hal_lookup(hal_collection_df)

    doi_values = df_to_process['doi'].tolist() if 'doi' in df_to_process.columns else [None] * total_rows
    title_values = df_to_process['Title'].tolist() if 'Title' in df_to_process.columns else [None] * total_rows
    results = [None] * total_rows
    errors = []

    # --- Passe 1 : DOI dans la collection ---
    pending_by_doi = {}
    for i, doi_value in enumerate(doi_values):
        if _is_blank(doi_value):
            continue
        doi_key = _doi_key(doi_value)
        row = hal_lookup['doi_index'].get(doi_key)
        if row:
            results[i] = _hal_row_result("Dans la collection", row)
        else:
            pending_by_doi.setdefault(doi_key, []).append(i)
    _set_progress(0.1)

    # --- Passe 2 : DOI dans tout HAL, par lots ---
    found_docs, doi_errors = _hal_find_dois(list(pending_by_doi.keys()))
    errors.extend(doi_errors)
    for doi_key, row_indices in pending_by_doi.items():
        doc = found_docs.get(doi_key)
        if doc is not None:
            for i in row_indices:
                results[i] = _hal_doc_result("Dans HAL mais hors de la collection", doc)
    _set_progress(0.3)

    # --- Passe 3 : titres dans la collection (local) ---
    pending_by_title = {}
    for i in range(total_rows):
        if results[i] is not None:
            continue
        title_value = title_values[i]
        has_doi = not _is_blank(doi_values[i])
        if _is_blank(title_value):
            if has_doi:
                results[i] = ["Pas de DOI valide", "", "", "", "", "", ""]
            else:
                results[i] = ["Données d'entrée insuffisantes (ni DOI ni Titre)", "", "", "", "", "", ""]
            continue
        title_str = str(title_value)
        local_result = _statut_titre_local(title_str, hal_lookup)
        if local_result:
            results[i] = local_result
        else:
            pending_by_title.setdefault(title_str, []).append(i)
    _set_progress(0.5)

    # --- Passe 4 : titres restants dans tout HAL (réseau, en parallèle) ---
    pending_titles = list(pending_by_title.keys())
    if pending_titles:
        with ThreadPoolExecutor(max_workers=10) as executor:
            futures = {executor.submit(_in_hal_raw, title): title for title in pending_titles}
            done_count = 0
            for future in tqdm(as_completed(futures), total=len(futures), desc="Vérification HAL (titres)"):
                title = futures[future]
                try:
                    hal_result, error = future.result()
                except Exception as e:
                    hal_result, error = ["Hors HAL", title, "", "", "", "", ""], f"titre '{title[:80]}' : {e}"
                if error:
                    errors.append(error)
                for i in pending_by_title[title]:
                    results[i] = list(hal_result)
                done_count += 1
                if done_count % 10 == 0 or done_count == len(futures):
                    _set_progress(0.5 + 0.5 * done_count / len(futures))

    _report_errors("API HAL", errors)

    for col_index, col_name in enumerate(HAL_OUTPUT_COLUMNS):
        df_to_process[col_name] = [res[col_index] for res in results]

    _set_progress(1.0)
    return df_to_process


class HalCollImporter:
    def __init__(self, collection_code: str, start_year_val=None, end_year_val=None):
        self.collection_code = str(collection_code).strip() if collection_code else ""
        self.start_year = start_year_val if start_year_val is not None else DEFAULT_START_YEAR
        self.end_year = end_year_val if end_year_val is not None else DEFAULT_END_YEAR

        self.num_docs_in_collection = self._get_num_docs()

    def _get_num_docs(self):
        try:
            query_params_count = {
                'q': '*:*',
                'fq': f'publicationDateY_i:[{self.start_year} TO {self.end_year}]',
                'rows': 0,
                'wt': 'json'
            }
            base_search_url = f"{HAL_API_ENDPOINT}{self.collection_code}/" if self.collection_code else HAL_API_ENDPOINT

            response_count = HTTP.get(base_search_url, params=query_params_count, timeout=15)
            response_count.raise_for_status()
            return response_count.json().get('response', {}).get('numFound', 0)
        except requests.exceptions.RequestException as e:
            st.error(f"Erreur API HAL (comptage) pour '{self.collection_code or 'HAL global'}': {e}")
            return 0
        except (KeyError, ValueError):
            st.error(f"Réponse API HAL (comptage) inattendue pour '{self.collection_code or 'HAL global'}'.")
            return 0

    def import_data(self):
        expected_cols = ['Hal_ids', 'DOIs', 'Titres', 'Types de dépôts',
                         'HAL Link', 'HAL Ext ID', 'HAL_URI', 'nti']
        if self.num_docs_in_collection == 0:
            st.info(f"Aucun document trouvé pour la collection '{self.collection_code or 'HAL global'}' entre {self.start_year} et {self.end_year}.")
            return pd.DataFrame(columns=expected_cols)

        all_docs_list = []
        rows_per_api_page = 1000
        current_api_cursor = "*"

        base_search_url = f"{HAL_API_ENDPOINT}{self.collection_code}/" if self.collection_code else HAL_API_ENDPOINT

        with tqdm(total=self.num_docs_in_collection, desc=f"Import HAL ({self.collection_code or 'Global'})") as pbar_hal:
            while True:
                query_params_page = {
                    'q': '*:*',
                    'fq': f'publicationDateY_i:[{self.start_year} TO {self.end_year}]',
                    'fl': HAL_FIELDS_TO_FETCH,
                    'rows': rows_per_api_page,
                    'sort': 'docid asc',
                    'cursorMark': current_api_cursor,
                    'wt': 'json'
                }
                try:
                    response_page = HTTP.get(base_search_url, params=query_params_page, timeout=45)
                    response_page.raise_for_status()
                    data_page = response_page.json()
                except requests.exceptions.RequestException as e:
                    st.error(f"Erreur API HAL (import page, curseur {current_api_cursor}): {e}")
                    break
                except ValueError:
                    st.error(f"Erreur décodage JSON (import page HAL, curseur {current_api_cursor}).")
                    break

                docs_on_current_page = data_page.get('response', {}).get('docs', [])
                if not docs_on_current_page:
                    break

                for doc_data in docs_on_current_page:
                    hal_titles_list = doc_data.get('title_s', [""])
                    if not isinstance(hal_titles_list, list): hal_titles_list = [str(hal_titles_list)]

                    for title_item in hal_titles_list:
                        all_docs_list.append({
                            'Hal_ids': doc_data.get('docid', ''),
                            'DOIs': str(doc_data.get('doiId_s', '')).lower() if doc_data.get('doiId_s') else '',
                            'Titres': str(title_item),
                            'Types de dépôts': doc_data.get('submitType_s', ''),
                            'HAL Link': doc_data.get('linkExtUrl_s', ''),
                            'HAL Ext ID': doc_data.get('linkExtId_s', ''),
                            'HAL_URI': doc_data.get('uri_s', '')
                        })
                pbar_hal.update(len(docs_on_current_page))

                next_api_cursor = data_page.get('nextCursorMark')
                if current_api_cursor == next_api_cursor or not next_api_cursor:
                    break
                current_api_cursor = next_api_cursor

        if not all_docs_list:
             return pd.DataFrame(columns=expected_cols)

        df_collection_hal = pd.DataFrame(all_docs_list)
        if 'Titres' in df_collection_hal.columns:
            df_collection_hal['nti'] = df_collection_hal['Titres'].apply(normalise)
        else:
            df_collection_hal['nti'] = ""

        return df_collection_hal


XLSX_MIME = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
# Caractères de contrôle refusés par le format xlsx (openpyxl lève une erreur s'il en rencontre).
_XLSX_ILLEGAL_CHARS = re.compile(r'[\x00-\x08\x0b\x0c\x0e-\x1f]')
_XLSX_MAX_CELL_LENGTH = 32767


def dataframe_to_csv_bytes(df):
    """CSV en UTF-8 avec BOM, pour qu'Excel reconnaisse directement les accents."""
    return df.to_csv(index=False).encode('utf-8-sig')


def _xlsx_cell_value(value):
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return None if value != value else value  # NaN -> cellule vide
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    if hasattr(value, 'item') and not isinstance(value, str):
        try:
            return _xlsx_cell_value(value.item())  # types numpy
        except (ValueError, AttributeError):
            pass
    text = _XLSX_ILLEGAL_CHARS.sub('', str(value))
    return text[:_XLSX_MAX_CELL_LENGTH]


def _write_xlsx_sheet(sheet, df):
    from openpyxl.styles import Alignment, Font, PatternFill
    from openpyxl.utils import get_column_letter

    columns = [str(col) for col in df.columns]
    sheet.append(columns)
    widths = [len(col) for col in columns]
    for row in df.itertuples(index=False, name=None):
        values = [_xlsx_cell_value(v) for v in row]
        sheet.append(values)
        for col_index, value in enumerate(values):
            if value is not None:
                widths[col_index] = max(widths[col_index], len(str(value)))
    # Une cellule texte commençant par « = » serait interprétée comme une formule.
    for row_cells in sheet.iter_rows(min_row=2):
        for cell in row_cells:
            if cell.data_type == 'f':
                cell.data_type = 's'

    header_font = Font(bold=True, color="FFFFFF")
    header_fill = PatternFill("solid", fgColor="1F4E78")
    for cell in sheet[1]:
        cell.font = header_font
        cell.fill = header_fill
        cell.alignment = Alignment(vertical="center")
    for col_index, width in enumerate(widths, start=1):
        sheet.column_dimensions[get_column_letter(col_index)].width = max(10, min(width + 2, 60))
    sheet.freeze_panes = "A2"
    if columns:
        sheet.auto_filter.ref = sheet.dimensions


def dataframe_to_xlsx_bytes(df, sheet_name="Résultats"):
    """
    Classeur Excel (.xlsx) : en-têtes en gras et figés, filtres automatiques et largeurs
    de colonnes ajustées. Les valeurs sont écrites comme du texte ou des nombres, jamais
    comme des formules (un titre commençant par « = » reste un titre).
    `df` peut être un DataFrame (une feuille nommée `sheet_name`) ou un dictionnaire
    {nom de feuille: DataFrame} pour un classeur à plusieurs feuilles.
    """
    from openpyxl import Workbook

    sheets = df if isinstance(df, dict) else {sheet_name: df}
    workbook = Workbook()
    workbook.remove(workbook.active)
    for name, sheet_df in sheets.items():
        _write_xlsx_sheet(workbook.create_sheet(str(name)[:31]), sheet_df)

    buffer = BytesIO()
    workbook.save(buffer)
    return buffer.getvalue()


def render_download_buttons(csv_bytes, xlsx_bytes, base_filename, label_suffix="", key_prefix="download"):
    """Boutons de téléchargement Excel et CSV côte à côte."""
    col_xlsx, col_csv = st.columns(2)
    with col_xlsx:
        st.download_button(
            label=f"📥 Télécharger en Excel (.xlsx){label_suffix}",
            data=xlsx_bytes, file_name=f"{base_filename}.xlsx", mime=XLSX_MIME,
            key=f"{key_prefix}_xlsx"
        )
    with col_csv:
        st.download_button(
            label=f"📥 Télécharger en CSV{label_suffix}",
            data=csv_bytes, file_name=f"{base_filename}.csv", mime="text/csv",
            key=f"{key_prefix}_csv"
        )


def merge_rows_with_sources(grouped_data):
    merged_ids_str = '|'.join(map(str, grouped_data['id'].dropna().astype(str).unique())) if 'id' in grouped_data.columns else None
    merged_sources_str = '|'.join(grouped_data['Data source'].dropna().astype(str).unique()) if 'Data source' in grouped_data.columns else None
    merged_row_content_dict = {}

    for column_name in grouped_data.columns:
        if column_name not in ['id', 'Data source']:
            unique_values_in_col = grouped_data[column_name].dropna().astype(str).unique()

            if len(unique_values_in_col) == 1:
                merged_row_content_dict[column_name] = unique_values_in_col[0]
            elif len(unique_values_in_col) > 1:
                merged_row_content_dict[column_name] = '|'.join(sorted(list(unique_values_in_col)))
            else:
                merged_row_content_dict[column_name] = pd.NA

    if merged_ids_str is not None: merged_row_content_dict['id'] = merged_ids_str
    if merged_sources_str is not None: merged_row_content_dict['Data source'] = merged_sources_str

    return pd.Series(merged_row_content_dict)


DOI_MISSING_VALUES = ['none', 'nan', '', '<na>', 'na']


def merge_duplicates_by_doi(combined_df):
    """
    Fusionne les lignes partageant le même DOI (publication trouvée dans plusieurs sources).
    Les lignes sans DOI sont conservées telles quelles, à la suite.

    Remplace le groupby('doi').apply(merge_rows_with_sources) sur tout le tableau : seuls
    les DOI réellement en double passent par la fusion ligne à ligne (lente), les autres
    sont repris directement. Ne dépend plus du comportement de groupby.apply, qui change
    d'une version de pandas à l'autre.
    """
    df = combined_df.copy()
    if 'doi' not in df.columns:
        df['doi'] = pd.NA

    doi_series = df['doi'].astype(str).map(clean_doi).str.lower().str.strip()
    df['doi'] = doi_series.astype(object).where(~doi_series.isin(DOI_MISSING_VALUES), pd.NA)

    has_doi = df['doi'].notna()
    with_doi_df = df[has_doi]
    without_doi_df = df[~has_doi]

    other_cols = [col for col in df.columns if col not in ('id', 'Data source')]
    ordered_cols = other_cols + [col for col in ('id', 'Data source') if col in df.columns]

    is_duplicated = with_doi_df['doi'].duplicated(keep=False)
    parts = [with_doi_df[~is_duplicated]]
    duplicated_df = with_doi_df[is_duplicated]
    if not duplicated_df.empty:
        merged_rows = []
        for doi_value, group in duplicated_df.groupby('doi', sort=False):
            merged_row = merge_rows_with_sources(group)
            merged_row['doi'] = doi_value
            merged_rows.append(merged_row)
        parts.append(pd.DataFrame(merged_rows))

    merged_with_doi = pd.concat(parts, ignore_index=True) if parts else with_doi_df
    if not merged_with_doi.empty:
        merged_with_doi = merged_with_doi.sort_values('doi', kind='stable')

    merged = pd.concat([merged_with_doi, without_doi_df], ignore_index=True)
    return merged.reindex(columns=ordered_cols)


def openalex_works_to_df(openalex_data):
    """Met les notices OpenAlex au format commun (Data source, Title, doi, id, Source title, Date)."""
    rows = []
    for work in openalex_data or []:
        primary_location = work.get('primary_location')
        source = primary_location.get('source') if isinstance(primary_location, dict) else None
        rows.append({
            'Data source': 'openalex',
            'Title': work.get('title'),
            'doi': clean_doi(work.get('doi')),
            'id': work.get('id'),
            'Source title': source.get('display_name') if isinstance(source, dict) else None,
            'Date': work.get('publication_date'),
        })
    return pd.DataFrame(rows, columns=['Data source', 'Title', 'doi', 'id', 'Source title', 'Date'])


def get_authors_from_crossref(doi_value):
    if _is_blank(doi_value):
        return ["DOI manquant pour Crossref"]

    doi_cleaned_for_api = str(doi_value).strip()
    url_crossref = f"https://api.crossref.org/works/{doi_cleaned_for_api}"

    try:
        response_crossref = _crossref_get(url_crossref, {}, timeout=10)
        response_crossref.raise_for_status()
        data_crossref = response_crossref.json()
    except requests.exceptions.Timeout:
        return ["Timeout Crossref"]
    except requests.exceptions.HTTPError as e:
        status_code = e.response.status_code if hasattr(e.response, 'status_code') else 'N/A'
        return [f"Erreur HTTP Crossref ({status_code})"]
    except requests.exceptions.RequestException as e_req:
        return [f"Erreur requête Crossref: {type(e_req).__name__}"]
    except ValueError:
        return ["Erreur JSON Crossref"]

    return _crossref_author_names(data_crossref.get('message', {}).get('author', []))


def _crossref_author_names(authors_data_list):
    author_names_list = []
    for author_entry in authors_data_list or []:
        if not isinstance(author_entry, dict): continue

        given_name = str(author_entry.get('given', '')).strip()
        family_name = str(author_entry.get('family', '')).strip()

        full_name = ""
        if given_name and family_name:
            full_name = f"{given_name} {family_name}"
        elif family_name:
            full_name = family_name
        elif given_name:
            full_name = given_name

        if full_name:
            author_names_list.append(full_name)

    return author_names_list


def _crossref_get(url, params, timeout=30):
    """GET Crossref avec nouvelles tentatives sur 429 (limite de débit)."""
    params = dict(params)
    params['mailto'] = CONTACT_EMAIL
    response = None
    for attempt in range(4):
        response = HTTP.get(url, params=params, headers={'Accept': 'application/json'}, timeout=timeout)
        if response.status_code != 429:
            break
        time.sleep(1.5 * (attempt + 1))
    return response


def fetch_crossref_authors_parallel(doi_values, batch_size=50, max_workers=3):
    """
    Auteurs Crossref pour une liste de DOI, dans l'ordre de `doi_values`.
    Les DOI sont interrogés par lots de 50 (« filter=doi:a,doi:b,... ») : une requête pour
    50 publications au lieu d'une par publication. En cas d'échec d'un lot, ses DOI sont
    repris un par un.
    """
    cleaned = ["" if _is_blank(d) else str(d).strip() for d in doi_values]
    unique_dois = [d for d in dict.fromkeys(cleaned) if d]
    # Une virgule dans un DOI casserait la syntaxe du filtre : ces DOI sont traités à l'unité.
    batchable = [d for d in unique_dois if ',' not in d]
    individual = [d for d in unique_dois if ',' in d]
    authors_by_doi = {}

    def _fetch_batch(batch):
        try:
            response = _crossref_get(
                "https://api.crossref.org/works",
                {'filter': ','.join(f'doi:{d}' for d in batch), 'rows': len(batch), 'select': 'DOI,author'}
            )
            response.raise_for_status()
            items = response.json().get('message', {}).get('items', [])
        except (requests.exceptions.RequestException, ValueError):
            return None
        return {str(item.get('DOI', '')).lower(): _crossref_author_names(item.get('author', [])) for item in items}

    batches = [batchable[i:i + batch_size] for i in range(0, len(batchable), batch_size)]
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        for batch, batch_result in zip(batches, tqdm(executor.map(_fetch_batch, batches), total=len(batches), desc="Récupération auteurs Crossref")):
            if batch_result is None:
                individual.extend(batch)
                continue
            for doi in batch:
                # DOI absent de la réponse = inconnu de Crossref (DOI DataCite, par exemple).
                authors_by_doi[doi] = batch_result.get(doi.lower(), ["Erreur HTTP Crossref (404)"])

    if individual:
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            for doi, authors in zip(individual, executor.map(get_authors_from_crossref, individual)):
                authors_by_doi[doi] = authors

    return [authors_by_doi[d] if d else ["DOI manquant pour Crossref"] for d in cleaned]


def normalize_name(name_to_normalize):
    if not isinstance(name_to_normalize, str): return ""
    
    name_lower = name_to_normalize.strip().lower()
    name_unaccented = ''.join(c for c in unicodedata.normalize('NFD', name_lower) 
                              if unicodedata.category(c) != 'Mn')
    name_cleaned_spaces = name_unaccented.replace('-', ' ').replace('.', ' ')
    name_single_spaced = re.sub(r'\s+', ' ', name_cleaned_spaces).strip()

    if ',' in name_single_spaced:
        parts = [part.strip() for part in name_single_spaced.split(',', 1)]
        if len(parts) == 2 and parts[0] and parts[1]: 
            return f"{parts[1]} {parts[0]}"
            
    return name_single_spaced


def get_initial_form(normalised_author_name):
    if not normalised_author_name: return ""
    
    name_parts = normalised_author_name.split()
    if len(name_parts) >= 2: 
        return f"{name_parts[0][0]} {name_parts[-1]}" 
    elif len(name_parts) == 1: 
        return normalised_author_name 
    return "" 
