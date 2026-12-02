"""
Moteur d'alignement des identifiants auteurs : annuaire de chercheurs <-> IdRef <-> HAL.

Aucune dépendance à Streamlit : tout est testable hors de l'application.
La logique reprend celle mise au point dans Druid (scripts/sync_idref*.cjs, sync_hal.cjs,
lib/align_common.cjs) :
  - comparaison des noms par jetons (exact / partiel / initiale) plutôt que par similarité de chaînes ;
  - un candidat HAL est une PERSONNE (person_i) regroupant toutes ses formes auteur ;
  - les identifiants croisés (ORCID, IdHAL, IdRef) priment sur le nom et départagent les homonymes ;
  - à défaut, un score de contexte départage les homonymes, sinon le cas reste « ambigu » ;
  - les identités mêlées et les identifiants contradictoires sont signalés, jamais tranchés.
"""
import re
import threading
import unicodedata
from concurrent.futures import ThreadPoolExecutor

import requests
from lxml import etree
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

IDREF_SOLR_URL = "https://www.idref.fr/Sru/Solr"
IDREF_NOTICE_URL = "https://www.idref.fr/{}.xml"
HAL_SEARCH_URL = "https://api.archives-ouvertes.fr/search/"
HAL_AUTHOR_URL = "https://api.archives-ouvertes.fr/ref/author/"
USER_AGENT = "c2LabHAL-auteurs/2.0 (https://github.com/GuillaumeGodet/c2labhal)"

MIN_BIRTH_YEAR = 1920
MIN_DEATH_YEAR = 2005
NOT_SCIENTIST_TOKENS = ['chanteur', 'dramaturge', 'journalist', 'poete', 'theater', 'theatre']

# Score de contexte (calibré dans Druid, sync_idref_qualinka.cjs)
CONTEXT_WEIGHTS = {'name': 0.40, 'source': 0.25, 'notes': 0.15, 'context': 0.05}
ACCEPT_THRESHOLD = 0.60
MARGIN_THRESHOLD = 0.08
MAX_SCORED_CANDIDATES = 15
STOP_WORDS = {'de', 'du', 'des', 'le', 'la', 'les', 'et', 'en', 'ne', 'ai', 'sur', 'au', 'aux', 'un', 'une',
              'the', 'of', 'and', 'for', 'in', 'ur', 'umr', 'ea', 'upr', 'cnrs', 'inserm', 'universite', 'university'}

IDREF_SOLR_FIELDS = "ppn_z,affcourt_z,persname_t,idsext_s"
HAL_AUTHOR_FIELDS = ("docid,form_i,person_i,fullName_s,firstName_s,lastName_s,valid_s,"
                     "idHal_s,idHal_i,orcidId_s,idrefId_s,emailDomain_s")

STATUS_LABELS = {
    'found': "trouvé",
    'ambiguous': "ambigu (homonymes)",
    'low_confidence': "variante de nom à vérifier",
    'not_found': "non trouvé",
    'error': "erreur réseau",
}


# ─────────────────────────────── HTTP ───────────────────────────────

def _build_session():
    session = requests.Session()
    retry = Retry(total=4, connect=3, read=3, status=4, backoff_factor=0.7,
                  status_forcelist=(429, 500, 502, 503, 504), allowed_methods=frozenset(["GET"]),
                  raise_on_status=False)
    adapter = HTTPAdapter(pool_connections=8, pool_maxsize=24, max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update({"User-Agent": USER_AGENT})
    return session


HTTP = _build_session()


def _get_json(url, params, timeout=30):
    resp = HTTP.get(url, params=params, timeout=timeout)
    resp.raise_for_status()
    return resp.json()


def parallel_map(func, items, max_workers=8, on_progress=None):
    """Applique func à chaque élément (ordre conservé), avec rappel de progression (fait, total)."""
    items = list(items)
    results = [None] * len(items)
    if not items:
        return results
    done = 0
    lock = threading.Lock()

    def _run(index):
        nonlocal done
        results[index] = func(items[index])
        with lock:
            done += 1
            current = done
        return current

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        for current in executor.map(_run, range(len(items))):
            if on_progress:
                on_progress(current, len(items))
    if on_progress:
        on_progress(len(items), len(items))
    return results


# ─────────────────────────────── Texte et identifiants ───────────────────────────────

def strip_accents(text):
    return ''.join(c for c in unicodedata.normalize('NFD', text) if unicodedata.category(c) != 'Mn')


def normalize(value):
    """Minuscules, sans accents, ponctuation remplacée par des espaces."""
    if value is None:
        return ''
    text = str(value).replace('\xa0', ' ')
    text = re.sub(r'[‐-―−]', '-', text)
    text = strip_accents(text).lower()
    text = re.sub(r'[!-/:-@\[-`{-~]', ' ', text)
    return re.sub(r'\s+', ' ', text).strip()


def name_tokens(value):
    """Jetons d'un nom ; les apostrophes sont supprimées (GUYONVARC'H = GUYONVARCH)."""
    return [t for t in normalize(re.sub(r"['’`]", '', str(value or ''))).split(' ') if t]


def clean_text(value):
    if value is None:
        return ''
    try:
        if value != value:  # NaN
            return ''
    except Exception:
        pass
    text = str(value).strip()
    return '' if text.lower() in ('nan', 'none', '<na>', 'nat') else text


def extract_ppns(raw):
    """Tous les PPN IdRef d'une valeur ("059384115", "https://www.idref.fr/059384115", liste...)."""
    if isinstance(raw, (list, tuple, set)):
        raw = ' '.join(str(x) for x in raw)
    found = re.findall(r'(?<![0-9A-Za-z-])([0-9]{8}[0-9Xx])(?![0-9A-Za-z-])', clean_text(raw))
    return list(dict.fromkeys(p.upper() for p in found))


def extract_orcids(raw):
    if isinstance(raw, (list, tuple, set)):
        raw = ' '.join(str(x) for x in raw)
    found = re.findall(r'(\d{4}-\d{4}-\d{4}-\d{3}[\dXx])', clean_text(raw))
    return list(dict.fromkeys(o.upper() for o in found))


def is_valid_orcid(orcid):
    """Contrôle de la clé ISO 7064 mod 11-2 d'un ORCID."""
    digits = str(orcid or '').replace('-', '').upper()
    if not re.fullmatch(r'\d{15}[\dX]', digits):
        return False
    total = 0
    for ch in digits[:15]:
        total = (total + int(ch)) * 2
    check = (12 - (total % 11)) % 11
    return ('X' if check == 10 else str(check)) == digits[15]


def extract_idhal(raw):
    """"https://cv.hal.science/prenom-nom" -> "prenom-nom"."""
    text = clean_text(raw).rstrip('/')
    if not text:
        return ''
    return text.split('/')[-1].strip().lower()


def name_match(query_first, query_last, candidate_full_name):
    """
    Compare le nom d'une personne (prénom + nom) au nom d'un candidat :
      'exact'   : mêmes jetons, dans n'importe quel ordre ;
      'partial' : tous les jetons du nom de famille présents et l'un des deux ensembles inclus
                  dans l'autre (prénom composé, deuxième prénom, particule...) ;
      'initial' : nom de famille identique et prénoms compatibles par leurs initiales (« L. Barbier ») ;
      None      : pas de correspondance.
    """
    q = set(name_tokens(f"{query_first or ''} {query_last or ''}"))
    c = set(name_tokens(candidate_full_name))
    if not q or not c:
        return None
    last_tokens = name_tokens(query_last or '')
    if last_tokens and not all(t in c for t in last_tokens):
        return None
    q_in_c = q <= c
    c_in_q = c <= q
    if q_in_c and c_in_q:
        return 'exact'
    if q_in_c or (c_in_q and len(c) >= 2):
        return 'partial'
    if last_tokens:
        q_first = [t for t in name_tokens(query_first or '') if t not in last_tokens]
        c_first = [t for t in name_tokens(candidate_full_name) if t not in last_tokens]
        if q_first and c_first and (any(len(t) == 1 for t in q_first) or any(len(t) == 1 for t in c_first)):
            pairs = list(zip(q_first, c_first))
            if all(a == b or ((len(a) == 1 or len(b) == 1) and a[0] == b[0]) for a, b in pairs):
                return 'initial'
    return None


_MATCH_RANK = {'exact': 3, 'partial': 2, 'initial': 1, None: 0}


def best_name_match(first, last, forms):
    best = None
    for form in forms:
        level = name_match(first, last, form)
        if _MATCH_RANK[level] > _MATCH_RANK[best]:
            best = level
            if best == 'exact':
                break
    return best


def heterogeneous_first_names(last_name, forms, first_name=''):
    """
    Soupçon d'identité mêlée : une forme porte un prénom complet (>= 3 lettres) étranger au nom de
    référence (première forme + prénom fourni), ex. « J. Mark Blanchard » sous « Julien Blanchard ».
    Renvoie (référence, forme) ou None. C'est un signal, jamais une décision.
    """
    def prefix_len(a, b):
        i = 0
        while i < len(a) and i < len(b) and a[i] == b[i]:
            i += 1
        return i

    def edit_le1(a, b):
        if abs(len(a) - len(b)) > 1:
            return False
        i = j = d = 0
        while i < len(a) and j < len(b):
            if a[i] == b[j]:
                i += 1
                j += 1
                continue
            d += 1
            if d > 1:
                return False
            if len(a) > len(b):
                i += 1
            elif len(b) > len(a):
                j += 1
            else:
                i += 1
                j += 1
        return d + (len(a) - i) + (len(b) - j) <= 1

    def same(a, b):
        return a == b or prefix_len(a, b) >= 4 or edit_le1(a, b)

    last_tokens = name_tokens(last_name)

    def first_tokens(form):
        return [t for t in name_tokens(form)
                if len(t) >= 3 and not t.isdigit() and not any(same(t, l) for l in last_tokens)]

    forms = [f for f in (forms or []) if f]
    if not forms:
        return None
    reference = first_tokens(forms[0]) + first_tokens(first_name)
    if not reference:
        return None
    for form in forms[1:]:
        tokens = first_tokens(form)
        if tokens and not any(same(t, r) for t in tokens for r in reference):
            return forms[0], form
    return None


def context_tokens(text):
    return [t for t in normalize(text).split(' ')
            if t and len(t) > 1 and t not in STOP_WORDS and not re.fullmatch(r'\d{1,4}', t)]


def _coverage(query_tokens, target_set):
    if not query_tokens:
        return 0.0
    return sum(1 for t in query_tokens if t in target_set) / len(query_tokens)


# ─────────────────────────────── IdRef ───────────────────────────────

def _solr_quote(value):
    return '"' + str(value).replace('\\', '\\\\').replace('"', '\\"') + '"'


def _parse_heading(heading):
    """« Latour, Bruno (1947-2022 ; philosophe) » -> (nom sans parenthèses, naissance, décès, qualificatif)."""
    heading = heading or ''
    name = re.sub(r'\s*\(.*\)\s*$', '', heading).strip()
    birth = death = None
    qualifier = ''
    m = re.search(r'\((.*)\)\s*$', heading)
    if m:
        inside = m.group(1)
        parts = [p.strip() for p in inside.split(';')]
        # Seules les années certaines (4 chiffres) comptent : « 19.. » ne dit rien de fiable.
        dates = re.match(r'^(\d{4}|[\d.?X]{2,4})?\s*-\s*(\d{4}|[\d.?X]{2,4})?', parts[0]) if parts else None
        if dates and (dates.group(1) or dates.group(2)):
            if dates.group(1) and re.fullmatch(r'\d{4}', dates.group(1)):
                birth = int(dates.group(1))
            if dates.group(2) and re.fullmatch(r'\d{4}', dates.group(2)):
                death = int(dates.group(2))
            parts = parts[1:]
        qualifier = ' ; '.join(p for p in parts if p)
    return name, birth, death, qualifier


def _candidate_from_solr(doc):
    heading = doc.get('affcourt_z') or ''
    name, birth, death, qualifier = _parse_heading(heading)
    forms = []
    for form in [heading] + list(doc.get('persname_t') or []):
        form_name = re.sub(r'\s*\(.*\)\s*$', '', form or '').strip()
        if form_name and form_name not in forms:
            forms.append(form_name)
    ext_ids = [str(x) for x in (doc.get('idsext_s') or [])]
    return {
        'ppn': str(doc.get('ppn_z') or '').upper(),
        'heading': heading, 'name': name, 'forms': forms,
        'birth': birth, 'death': death, 'qualifier': qualifier,
        'ext_ids': ext_ids, 'orcids': extract_orcids(ext_ids),
        'matched_ids': [], 'name_level': None, 'notice': None,
    }


def idref_search_by_name(first, last, rows=60):
    """Notices de personnes dont une forme du nom contient tous les jetons du prénom et du nom."""
    tokens = [t for t in dict.fromkeys(normalize(f"{first or ''} {last or ''}").split(' ')) if len(t) > 1]
    if not tokens:
        return []
    query = f"persname_t:({' AND '.join(tokens)}) AND recordtype_z:a"
    data = _get_json(IDREF_SOLR_URL, {'q': query, 'wt': 'json', 'fl': IDREF_SOLR_FIELDS, 'rows': rows, 'sort': 'score desc'})
    return [_candidate_from_solr(d) for d in data.get('response', {}).get('docs', []) if d.get('ppn_z')]


def idref_search_by_external_ids(values, chunk_size=40, max_workers=4):
    """
    Notices IdRef portant un des identifiants externes donnés (ORCID, IdHAL...).
    Renvoie {valeur en minuscules: [candidats]}. Une requête pour 40 identifiants.
    """
    values = [v for v in dict.fromkeys(str(v).strip() for v in values) if v]
    index = {}
    if not values:
        return index

    def _fetch(chunk):
        query = 'idsext_s:(' + ' OR '.join(_solr_quote(v) for v in chunk) + ') AND recordtype_z:a'
        try:
            data = _get_json(IDREF_SOLR_URL, {'q': query, 'wt': 'json', 'fl': IDREF_SOLR_FIELDS, 'rows': len(chunk) * 4})
            return data.get('response', {}).get('docs', [])
        except (requests.exceptions.RequestException, ValueError):
            return []

    wanted = {v.lower() for v in values}
    chunks = [values[i:i + chunk_size] for i in range(0, len(values), chunk_size)]
    for docs in parallel_map(_fetch, chunks, max_workers=max_workers):
        for doc in docs or []:
            for ext in doc.get('idsext_s') or []:
                key = str(ext).strip().lower()
                if key in wanted:
                    index.setdefault(key, []).append(_candidate_from_solr(doc))
    return index


class NoticeCache:
    """Notices d'autorité IdRef (UNIMARC XML) analysées, téléchargées une seule fois chacune."""

    def __init__(self):
        self._cache = {}
        self._lock = threading.Lock()

    def get(self, ppn):
        ppn = str(ppn).upper()
        with self._lock:
            if ppn in self._cache:
                return self._cache[ppn]
        notice = fetch_idref_notice(ppn)
        with self._lock:
            self._cache[ppn] = notice
        return notice


def fetch_idref_notice(ppn):
    """
    Notice IdRef analysée : {'ppn', 'status': ok|redirected|missing|error, 'requested', nom, variantes,
    dates, identifiants typés (035), notes (340), rattachements (510), sources (810)}.
    Une notice fusionnée redirige vers la notice qui la remplace : status = 'redirected'.
    """
    result = {'requested': ppn, 'ppn': ppn, 'status': 'error'}
    try:
        resp = HTTP.get(IDREF_NOTICE_URL.format(ppn), timeout=20)
    except requests.exceptions.RequestException:
        return result
    if resp.status_code == 404:
        result['status'] = 'missing'
        return result
    if resp.status_code != 200 or not resp.content:
        return result
    try:
        root = etree.fromstring(resp.content)
    except etree.XMLSyntaxError:
        return result

    def local(tag):
        return tag.rsplit('}', 1)[-1] if isinstance(tag, str) else ''

    fields = []
    control = {}
    for element in root.iter():
        tag_name = local(element.tag)
        if tag_name == 'controlfield':
            control.setdefault(element.get('tag'), (element.text or '').strip())
        elif tag_name == 'datafield':
            subs = [(s.get('code'), (s.text or '').strip()) for s in element if local(s.tag) == 'subfield']
            fields.append((element.get('tag'), subs))

    def sub(subs, code):
        return next((text for c, text in subs if c == code), '')

    info = {'last_name': '', 'first_name': '', 'qualifier': '', 'variants': [], 'birth': None, 'death': None,
            'external_ids': {}, 'notes': [], 'affiliations': [], 'sources': [], 'isni': '', 'gender': None}
    for tag, subs in fields:
        if tag == '200' and not info['last_name']:
            info['last_name'], info['first_name'], info['qualifier'] = sub(subs, 'a'), sub(subs, 'b'), sub(subs, 'c')
        elif tag == '400':
            variant = f"{sub(subs, 'b')} {sub(subs, 'a')}".strip()
            if variant and variant not in info['variants']:
                info['variants'].append(variant)
        elif tag == '103':
            for code, key in (('a', 'birth'), ('b', 'death')):
                value = sub(subs, code).strip()
                if re.fullmatch(r'\d{4}(\d{4})?', value):
                    info[key] = int(value[:4])
        elif tag == '010' and not info['isni']:
            info['isni'] = sub(subs, 'a')
        elif tag == '035':
            source, value = sub(subs, '2').upper(), sub(subs, 'a')
            if source and value:
                info['external_ids'].setdefault(source, []).append(value)
        elif tag in ('300', '340'):
            note = sub(subs, 'a')
            if note:
                info['notes'].append(note)
        elif tag == '510':
            label = ' '.join(x for x in (sub(subs, 'a'), sub(subs, 'c')) if x)
            if label:
                info['affiliations'].append(label)
        elif tag == '810':
            source_text = sub(subs, 'a')
            if source_text:
                info['sources'].append(source_text)
        elif tag == '120':
            info['gender'] = {'aa': 'F', 'ba': 'M'}.get(sub(subs, 'a'))

    final_ppn = (control.get('001') or ppn).upper()
    ext = info['external_ids']
    result.update(info)
    result.update({
        'ppn': final_ppn,
        'status': 'redirected' if final_ppn != str(ppn).upper() else 'ok',
        'full_name': f"{info['first_name']} {info['last_name']}".strip(),
        'orcid': (extract_orcids(ext.get('ORCID', [])) or [''])[0],
        'idhal': (ext.get('HAL', []) or ext.get('IDHAL', []) or [''])[0].strip().lower(),
    })
    return result


def _notice_forms(notice):
    return [f for f in [notice.get('full_name')] + list(notice.get('variants') or []) if f]


def _candidate_from_notice(notice):
    heading = f"{notice.get('last_name', '')}, {notice.get('first_name', '')}".strip(', ')
    if notice.get('qualifier'):
        heading += f" ({notice['qualifier']})"
    return {
        'ppn': notice['ppn'], 'heading': heading, 'name': notice.get('full_name', ''),
        'forms': _notice_forms(notice), 'birth': notice.get('birth'), 'death': notice.get('death'),
        'qualifier': notice.get('qualifier', ''), 'ext_ids': [], 'orcids': [notice['orcid']] if notice.get('orcid') else [],
        'matched_ids': [], 'name_level': None, 'notice': notice,
    }


def _context_score(ctx_tokens, candidate):
    """Score de contexte façon Qualinka/Druid : part du contexte corroborée par la notice du candidat."""
    notice = candidate.get('notice') or {}
    comps = {'name': 1.0}
    if ctx_tokens:
        notes_text = ' '.join([candidate.get('qualifier', '')] + list(notice.get('notes') or []) + list(notice.get('affiliations') or []))
        sources_text = ' '.join(notice.get('sources') or [])
        comps['notes'] = _coverage(ctx_tokens, set(context_tokens(notes_text)))
        comps['source'] = _coverage(ctx_tokens, set(context_tokens(sources_text)))
        comps['context'] = _coverage(ctx_tokens, set(context_tokens(notes_text + ' ' + sources_text)))
    num = sum(CONTEXT_WEIGHTS[k] * v for k, v in comps.items())
    den = sum(CONTEXT_WEIGHTS[k] for k in comps)
    return num / den if den else 0.0


def _is_not_scientist(candidate):
    text = normalize(' '.join([candidate.get('qualifier', '')] + list((candidate.get('notice') or {}).get('notes') or [])))
    return any(token in text for token in NOT_SCIENTIST_TOKENS)


def _empty_idref_result():
    return {'idref_ppn': '', 'idref_status': 'not_found', 'idref_confiance': '', 'idref_preuves': '',
            'idref_ppn_list': '', 'nb_match': 0, 'match_info': '', 'alt_names': '', 'idref_orcid': '',
            'idref_idhal': '', 'idref_description': '', '_candidates': [], '_alerts': []}


def align_idref_person(person, ext_index, notices, ctx_tokens=None,
                       min_birth_year=MIN_BIRTH_YEAR, min_death_year=MIN_DEATH_YEAR):
    """
    Cherche la notice IdRef d'une personne.
    person : {'first', 'last', 'alt_names': [...], 'orcids': [...], 'idhals': [...], 'ppns': [...]}
             ('ppns' = IdRef déjà déclarés dans HAL ou dans le fichier)
    ext_index : résultat de idref_search_by_external_ids pour tous les ORCID / IdHAL connus.
    """
    result = _empty_idref_result()
    first, last = person.get('first', ''), person.get('last', '')
    known_names = [f"{first} {last}".strip()] + list(person.get('alt_names') or [])
    candidates = {}
    alerts = []

    def add(candidate, matched=None):
        existing = candidates.setdefault(candidate['ppn'], candidate)
        if matched and matched not in existing['matched_ids']:
            existing['matched_ids'].append(matched)
        return existing

    # 1. IdRef déjà déclaré (profil HAL ou fichier) : on relit la notice pour la vérifier.
    for ppn in person.get('ppns') or []:
        notice = notices.get(ppn)
        if notice['status'] == 'missing':
            alerts.append(f"IdRef déclaré {ppn} introuvable (notice supprimée ?)")
        elif notice['status'] == 'error':
            alerts.append(f"IdRef déclaré {ppn} : notice non lue (erreur réseau)")
            result['idref_status'] = 'error'
        else:
            if notice['status'] == 'redirected':
                alerts.append(f"IdRef déclaré {ppn} fusionné dans {notice['ppn']} : à mettre à jour")
            add(_candidate_from_notice(notice), 'IdRef déclaré')

    # 2. Identifiants croisés : notices IdRef portant le même ORCID ou le même IdHAL.
    for orcid in person.get('orcids') or []:
        for candidate in ext_index.get(orcid.lower(), []):
            add(dict(candidate, matched_ids=[]), 'ORCID')
    for idhal in person.get('idhals') or []:
        for candidate in ext_index.get(idhal.lower(), []):
            notice = notices.get(candidate['ppn'])  # idsext_s n'est pas typé : on vérifie que c'est bien un IdHAL
            if notice.get('idhal') == idhal.lower():
                add(dict(candidate, matched_ids=[], notice=notice), 'IdHAL')

    # 3. Recherche par nom (inutile si un IdRef déclaré est confirmé par le nom).
    confirmed = any('IdRef déclaré' in c['matched_ids'] and best_name_match(first, last, c['forms']) for c in candidates.values())
    if not confirmed and (first or last):
        searched = set()
        for full_name in known_names[:3]:
            key = frozenset(name_tokens(full_name))
            if not key or key in searched:
                continue
            searched.add(key)
            try:
                found = idref_search_by_name(full_name, '') if full_name != known_names[0] else idref_search_by_name(first, last)
            except (requests.exceptions.RequestException, ValueError):
                result['idref_status'] = 'error'
                continue
            for candidate in found:
                add(candidate)

    # Niveau de correspondance du nom et filtres (dates, non scientifiques).
    kept = []
    for candidate in candidates.values():
        level = best_name_match(first, last, candidate['forms'])
        for alt in (person.get('alt_names') or []):
            if level == 'exact':
                break
            alt_level = best_name_match(alt, '', candidate['forms'])
            if _MATCH_RANK[alt_level] > _MATCH_RANK[level] and alt_level == 'exact':
                level = 'exact'
        candidate['name_level'] = level
        candidate['name_level_main'] = best_name_match(first, last, candidate['forms'])
        if not candidate['matched_ids']:
            if not level:
                continue
            if candidate['birth'] and candidate['birth'] < min_birth_year:
                continue
            if candidate['death'] and candidate['death'] < min_death_year:
                continue
            if _is_not_scientist(candidate):
                continue
        kept.append(candidate)

    person_orcids = {o.upper() for o in person.get('orcids') or []}

    def conflicting_orcid(candidate):
        cand_orcids = {o.upper() for o in candidate.get('orcids') or []}
        return bool(person_orcids and cand_orcids and not (person_orcids & cand_orcids))

    crossed = [c for c in kept if c['matched_ids']]
    strong_ids = [c for c in crossed if c['name_level_main']]
    for candidate in crossed:
        if not candidate['name_level_main']:
            alerts.append(f"IdRef {candidate['ppn']} ({candidate['heading']}) lié par {', '.join(candidate['matched_ids'])} mais nom divergent")
    by_name = [c for c in kept if not c['matched_ids']]
    exact = [c for c in by_name if c['name_level'] == 'exact']
    near = [c for c in by_name if c['name_level'] in ('partial', 'initial')]

    best, confidence, evidence, status = None, '', [], result['idref_status']
    listed = []
    if strong_ids:
        strong_ids.sort(key=lambda c: (-len(c['matched_ids']), c['ppn']))
        best = strong_ids[0]
        status, confidence = 'found', 'fort'
        evidence.append("identifiant croisé : " + ', '.join(best['matched_ids']))
        if best['name_level'] != 'exact':
            evidence.append(f"nom {'partiel' if best['name_level'] == 'partial' else 'par initiale'}")
        if len(strong_ids) > 1:
            alerts.append("plusieurs notices IdRef pour la même personne (doublon ?) : " + ', '.join(c['ppn'] for c in strong_ids))
        listed = strong_ids
    elif crossed and not exact:
        status, confidence = 'low_confidence', 'faible'
        evidence.append("identifiant croisé mais nom divergent")
        listed = crossed
    elif exact:
        if len(exact) > 1:
            for candidate in exact[:MAX_SCORED_CANDIDATES]:
                if candidate.get('notice') is None:
                    candidate['notice'] = notices.get(candidate['ppn'])
                    if candidate['notice'].get('orcid'):
                        candidate['orcids'] = [candidate['notice']['orcid']]
        compatible = [c for c in exact if not conflicting_orcid(c)]
        rejected = len(exact) - len(compatible)
        if len(compatible) == 1:
            best = compatible[0]
            status, confidence = 'found', 'moyen'
            evidence.append("seule notice au nom exact" + (f" ({rejected} homonyme(s) écarté(s) : ORCID différent)" if rejected else ""))
            listed = [best]
        elif not compatible:
            status, confidence = 'low_confidence', 'faible'
            evidence.append("nom exact mais ORCID différent de celui connu")
            listed = exact
        else:
            scored = sorted(((_context_score(ctx_tokens, c), c) for c in compatible[:MAX_SCORED_CANDIDATES]),
                            key=lambda pair: -pair[0])
            top_score, top = scored[0]
            margin = top_score - scored[1][0]
            if ctx_tokens and top_score >= ACCEPT_THRESHOLD and margin >= MARGIN_THRESHOLD:
                best = top
                status, confidence = 'found', 'moyen'
                evidence.append(f"{len(compatible)} homonymes départagés par le contexte (score {top_score:.2f}, écart {margin:.2f})")
            else:
                status = 'ambiguous'
                evidence.append(f"{len(compatible)} notices au nom exact, non départagées")
            listed = [c for _, c in scored] + compatible[MAX_SCORED_CANDIDATES:]
    elif near:
        status, confidence = 'low_confidence', 'faible'
        evidence.append("aucun nom exact ; variante(s) : prénom composé, deuxième prénom ou initiale")
        listed = near
    elif status != 'error':
        status = 'not_found'

    if best is not None:
        notice = best.get('notice') or notices.get(best['ppn'])
        best['notice'] = notice
        if notice.get('status') in ('ok', 'redirected'):
            result['idref_orcid'] = notice.get('orcid', '')
            result['idref_idhal'] = notice.get('idhal', '')
            result['idref_description'] = '; '.join(notice.get('notes') or [])
            result['alt_names'] = '; '.join(notice.get('variants') or [])
            result['idref_ppn'] = notice['ppn']
        else:
            result['idref_ppn'] = best['ppn']
            result['idref_orcid'] = (best.get('orcids') or [''])[0]
        if conflicting_orcid(dict(best, orcids=[result['idref_orcid']] if result['idref_orcid'] else [])):
            alerts.append(f"ORCID différents : IdRef {result['idref_orcid']} / connu {', '.join(sorted(person_orcids))}")
            if confidence == 'moyen':
                confidence = 'faible'
        result['match_info'] = best['heading'] or best['name']
    elif listed:
        result['match_info'] = '; '.join(f"{c['ppn']} : {c['heading'] or c['name']}" for c in listed[:10])

    result.update({
        'idref_status': status, 'idref_confiance': confidence, 'idref_preuves': ' ; '.join(evidence),
        'idref_ppn_list': '|'.join(dict.fromkeys(c['ppn'] for c in listed)) if listed else result['idref_ppn'],
        'nb_match': len(listed), '_candidates': listed, '_alerts': alerts,
    })
    return result


# ─────────────────────────────── HAL ───────────────────────────────

def parse_struct_ids(struct_ids):
    if isinstance(struct_ids, str):
        struct_ids = re.split(r'[,;\s]+', struct_ids)
    return [s for s in dict.fromkeys(str(x).strip() for x in (struct_ids or [])) if s.isdigit()]


def hal_structure_author_forms(struct_ids, year_min, year_max):
    """
    Formes auteur affiliées aux structures dans leurs publications, avec le nombre de documents.
    Une seule requête à facette par structure (au lieu de télécharger toutes les publications).
    Renvoie ({docid forme-personne: {'name', 'nb_docs'}}, {id structure: nom}).
    """
    forms, struct_names = {}, {}
    for struct_id in parse_struct_ids(struct_ids):
        data = _get_json(HAL_SEARCH_URL, {
            'q': f"structId_i:{struct_id} AND producedDateY_i:[{int(year_min)} TO {int(year_max)}]",
            'rows': 0, 'wt': 'json', 'facet': 'true', 'facet.field': 'structHasAuthId_fs',
            'facet.prefix': f"{struct_id}_FacetSep_", 'facet.limit': -1, 'facet.mincount': 1,
        }, timeout=120)
        values = data.get('facet_counts', {}).get('facet_fields', {}).get('structHasAuthId_fs', [])
        for value, count in zip(values[0::2], values[1::2]):
            try:
                struct_part, author_part = value.split('_JoinSep_', 1)
                struct_names.setdefault(struct_id, struct_part.split('_FacetSep_', 1)[1])
                docid, name = author_part.split('_FacetSep_', 1)
            except (ValueError, IndexError):
                continue
            entry = forms.setdefault(docid, {'name': name, 'nb_docs': 0})
            entry['nb_docs'] += int(count)
    return forms, struct_names


def _hal_ref_author(query, rows):
    data = _get_json(HAL_AUTHOR_URL, {'q': query, 'wt': 'json', 'fl': HAL_AUTHOR_FIELDS, 'rows': rows})
    return data.get('response', {}).get('docs', [])


def _hal_batch(field, values, chunk_size, rows_per_value, quote=False, max_workers=4, on_progress=None):
    values = list(dict.fromkeys(values))
    chunks = [values[i:i + chunk_size] for i in range(0, len(values), chunk_size)]

    def _fetch(chunk):
        terms = ' OR '.join(_solr_quote(v) if quote else str(v) for v in chunk)
        try:
            return _hal_ref_author(f"{field}:({terms})", rows=len(chunk) * rows_per_value)
        except (requests.exceptions.RequestException, ValueError):
            return None

    docs, failed = [], 0
    for chunk_docs in parallel_map(_fetch, chunks, max_workers=max_workers, on_progress=on_progress):
        if chunk_docs is None:
            failed += 1
        else:
            docs.extend(chunk_docs)
    return docs, failed


def _as_list(value):
    if value is None:
        return []
    return list(value) if isinstance(value, (list, tuple)) else [value]


def group_forms_by_person(docs):
    """
    Regroupe des formes auteur (docs /ref/author) par personne HAL (person_i).
    Renvoie ({person_i: personne}, [formes sans personne]).
    """
    persons, orphans = {}, []
    for doc in docs or []:
        name = doc.get('fullName_s') or f"{doc.get('firstName_s') or ''} {doc.get('lastName_s') or ''}".strip()
        form = {'docid': doc.get('docid', ''), 'name': name, 'first': doc.get('firstName_s') or '',
                'last': doc.get('lastName_s') or '', 'valid': doc.get('valid_s') or ''}
        try:
            person_id = int(doc.get('person_i') or doc.get('idHal_i') or 0)
        except (TypeError, ValueError):
            person_id = 0
        if not person_id:
            orphans.append(form)
            continue
        person = persons.setdefault(person_id, {
            'person_i': person_id, 'idhal': '', 'first': '', 'last': '', 'name': '', 'forms': [],
            'orcids': [], 'idrefs': [], 'emails': [], 'nb_docs': 0, 'orphan_forms': [], 'valid': '',
        })
        if not any(f['docid'] == form['docid'] for f in person['forms']):
            person['forms'].append(form)
        slug = extract_idhal(doc.get('idHal_s'))
        if slug and not person['idhal']:
            person['idhal'] = slug
        if form['valid'] == 'PREFERRED' and not person['name']:
            person['name'], person['first'], person['last'] = name, form['first'], form['last']
            person['valid'] = 'PREFERRED'
        for email in _as_list(doc.get('emailDomain_s')):
            if email and email not in person['emails']:
                person['emails'].append(email)
        for orcid in extract_orcids(_as_list(doc.get('orcidId_s'))):
            if orcid not in person['orcids']:
                person['orcids'].append(orcid)
        for ppn in extract_ppns(_as_list(doc.get('idrefId_s'))):
            if ppn not in person['idrefs']:
                person['idrefs'].append(ppn)
    for person in persons.values():
        if not person['name'] and person['forms']:
            form = person['forms'][0]
            person['name'], person['first'], person['last'] = form['name'], form['first'], form['last']
            person['valid'] = form['valid']
    return persons, orphans


def _distinct_names(forms):
    return list(dict.fromkeys(f['name'] for f in forms if f.get('name')))


def hal_extract_structure_persons(struct_ids, year_min, year_max, on_progress=None):
    """
    Auteurs HAL des structures, regroupés par PERSONNE HAL.
    Renvoie {'persons': [...], 'orphans': [groupes de formes sans personne], 'struct_names', 'nb_forms', 'errors'}.
      - une personne porte toutes ses formes auteur (pas seulement celles vues dans la structure),
        son IdHAL, ses ORCID / IdRef, ses domaines de messagerie et le nombre de documents de la structure ;
      - une forme sans personne (INCOMING) dont le nom est exactement celui d'une personne de l'extraction
        lui est rattachée comme « forme à rattacher » ; les autres sont regroupées par nom.
    """
    forms, struct_names = hal_structure_author_forms(struct_ids, year_min, year_max)
    person_docs = {}
    orphan_ids = []
    for docid, entry in forms.items():
        form_id, _, person_id = docid.partition('-')
        if person_id and person_id != '0':
            person_docs[person_id] = person_docs.get(person_id, 0) + entry['nb_docs']
        else:
            orphan_ids.append(docid)

    errors = 0
    # Toutes les formes des personnes (pour connaître leur nom préféré et leurs identifiants).
    docs, failed = _hal_batch('person_i', list(person_docs.keys()), chunk_size=60, rows_per_value=40, on_progress=on_progress)
    errors += failed
    persons, _ = group_forms_by_person(docs)
    for person_id, nb_docs in person_docs.items():
        person = persons.get(int(person_id))
        if person:
            person['nb_docs'] = nb_docs
    persons = {pid: p for pid, p in persons.items() if str(pid) in person_docs}

    # Formes sans personne : prénom / nom détaillés.
    orphan_docs, failed = _hal_batch('docid', orphan_ids, chunk_size=80, rows_per_value=1, quote=True)
    errors += failed
    _, orphan_forms = group_forms_by_person(orphan_docs)
    for form in orphan_forms:
        form['nb_docs'] = forms.get(form['docid'], {}).get('nb_docs', 0)

    by_tokens = {}
    for person in persons.values():
        for name in _distinct_names(person['forms']):
            by_tokens.setdefault(frozenset(name_tokens(name)), set()).add(person['person_i'])
    by_last_token = {}
    for person in persons.values():
        for name in _distinct_names(person['forms']):
            for token in set(name_tokens(name)):
                by_last_token.setdefault(token, set()).add(person['person_i'])

    def probable_owner(form):
        """Seule personne de l'extraction compatible avec une forme abrégée (« B. Huet » -> Benoit Huet)."""
        last_tokens = name_tokens(form['last'])
        if not last_tokens or not name_tokens(form['first']):
            return None
        pools = [by_last_token.get(t, set()) for t in last_tokens]
        owners = [pid for pid in set.intersection(*pools)
                  if best_name_match(form['first'], form['last'], _distinct_names(persons[pid]['forms'])) in ('initial', 'partial')]
        return owners[0] if len(owners) == 1 else None

    orphan_groups = {}
    for form in orphan_forms:
        key = frozenset(name_tokens(form['name']))
        owners = by_tokens.get(key, set())
        if key and len(owners) == 1:
            persons[next(iter(owners))]['orphan_forms'].append(form)
            continue
        owner = probable_owner(form) if not owners else None
        if owner is not None:
            form['probable'] = True
            persons[owner]['orphan_forms'].append(form)
            continue
        group = orphan_groups.setdefault(key or form['docid'], {
            'person_i': 0, 'idhal': '', 'first': form['first'], 'last': form['last'], 'name': form['name'],
            'forms': [], 'orcids': [], 'idrefs': [], 'emails': [], 'nb_docs': 0, 'orphan_forms': [], 'valid': 'INCOMING',
        })
        group['forms'].append(form)
        group['nb_docs'] += form['nb_docs']

    return {'persons': list(persons.values()), 'orphans': list(orphan_groups.values()),
            'struct_names': struct_names, 'nb_forms': len(forms), 'errors': errors}


def pick_primary(persons):
    """Personne principale parmi plusieurs : celle qui a un IdHAL, sinon le plus de documents."""
    return sorted(persons, key=lambda p: (not p.get('idhal'), -(p.get('nb_docs') or 0), p.get('person_i') or 0))


def hal_search_persons(first, last, orcids=(), ppns=(), idhals=()):
    """
    Personnes HAL correspondant à une personne, dans tout HAL : par identifiants croisés puis par nom.
    Renvoie (liste de personnes avec 'matched_ids' et 'name_level', erreur réseau ?).
    """
    docs, derived, error = [], {}, False

    def run(query, label=None):
        nonlocal error
        try:
            found = _hal_ref_author(query, rows=80)
        except (requests.exceptions.RequestException, ValueError):
            error = True
            return
        docs.extend(found)
        if label:
            for person_id in group_forms_by_person(found)[0]:
                derived.setdefault(person_id, []).append(label)

    for orcid in orcids:
        run(f"orcidId_s:{_solr_quote('https://orcid.org/' + orcid)}", 'ORCID')
    for ppn in ppns:
        run(f"idrefId_s:{_solr_quote('https://www.idref.fr/' + ppn)}", 'IdRef')
    for idhal in idhals:
        run(f"idHal_s:{_solr_quote(idhal)}", 'IdHAL')
    tokens = [t for t in dict.fromkeys(normalize(f"{first} {last}").split(' ')) if len(t) > 1]
    if tokens:
        run(f"text:({' AND '.join(tokens)}) AND valid_s:(PREFERRED OR OLD)")

    persons, _ = group_forms_by_person(docs)
    kept = []
    for person in persons.values():
        person['matched_ids'] = list(dict.fromkeys(derived.get(person['person_i'], [])))
        person['name_level'] = best_name_match(first, last, _distinct_names(person['forms']))
        if person['name_level'] or person['matched_ids']:
            kept.append(person)
    return kept, error


# ─────────────────────────────── Rapprochement fichier <-> HAL ───────────────────────────────

class HalIndex:
    """Index des personnes HAL (et groupes de formes sans personne) par identifiant et par jetons du nom."""

    def __init__(self, entities):
        self.entities = entities
        self.by_token = {}
        self.by_orcid, self.by_idhal, self.by_ppn = {}, {}, {}
        for idx, entity in enumerate(entities):
            entity['_names'] = _distinct_names(entity['forms'] + entity.get('orphan_forms', []))
            for name in entity['_names']:
                for token in set(name_tokens(name)):
                    self.by_token.setdefault(token, set()).add(idx)
            for orcid in entity['orcids']:
                self.by_orcid.setdefault(orcid.upper(), set()).add(idx)
            for ppn in entity['idrefs']:
                self.by_ppn.setdefault(ppn.upper(), set()).add(idx)
            if entity['idhal']:
                self.by_idhal.setdefault(entity['idhal'], set()).add(idx)

    def match(self, first, last, orcids=(), ppns=(), idhals=()):
        """Renvoie [(entité, niveau de nom, identifiants concordants)] triée du plus sûr au moins sûr."""
        hits = {}
        for label, values, index in (('ORCID', [o.upper() for o in orcids], self.by_orcid),
                                     ('IdRef', [p.upper() for p in ppns], self.by_ppn),
                                     ('IdHAL', [h.lower() for h in idhals], self.by_idhal)):
            for value in values:
                for idx in index.get(value, ()):
                    hits.setdefault(idx, []).append(label)
        last_tokens = name_tokens(last) or name_tokens(first)
        pools = [self.by_token.get(t, set()) for t in last_tokens]
        for idx in (set.intersection(*pools) if pools else set()):
            hits.setdefault(idx, [])
        matches = []
        for idx, matched_ids in hits.items():
            entity = self.entities[idx]
            level = best_name_match(first, last, entity['_names'])
            if level or matched_ids:
                matches.append((entity, level, list(dict.fromkeys(matched_ids))))
        matches.sort(key=lambda m: (-len(m[2]), -_MATCH_RANK[m[1]], not m[0]['idhal'], -(m[0]['nb_docs'] or 0)))
        return matches


# ─────────────────────────────── Chaîne complète ───────────────────────────────

HAL_LEVEL_LABELS = {'exact': "nom exact", 'partial': "nom partiel (à vérifier)", 'initial': "initiale du prénom (à vérifier)"}


def _person_label(person):
    label = str(person.get('person_i') or 'sans personne')
    if person.get('idhal'):
        label += f" ({person['idhal']})"
    return f"{label} {person.get('name', '')}".strip()


def _new_row(first, last, source, extra=None, ids=None, context=''):
    ids = ids or {}
    return {'first': first, 'last': last, 'source': source, 'extra': dict(extra or {}), 'context': context,
            'file_orcids': list(ids.get('orcids', [])), 'file_ppns': list(ids.get('ppns', [])),
            'file_idhals': list(ids.get('idhals', [])),
            'hal': None, 'hal_others': [], 'hal_orphans': [], 'hal_match': '', 'hal_candidates': [],
            'hal_foreign': [], 'idref': None}


def _attach_hal(row, matches):
    """Rattache à une ligne du fichier les entités HAL retenues (personnes et formes sans personne)."""
    with_ids = [m for m in matches if m[2]]
    exact_all = [m for m in matches if m[1] == 'exact' and not m[2]]
    # Une forme auteur au nom de la personne, mais rattachée à une personne HAL qui porte un autre nom
    # (forme revendiquée par quelqu'un d'autre) : soupçon d'identité mêlée, jamais un rattachement sûr.
    exact = [m for m in exact_all if not m[0]['person_i'] or name_match(row['first'], row['last'], m[0]['name'])]
    foreign = [m[0] for m in exact_all if m not in exact]
    if foreign:
        row['hal_foreign'] = foreign
    weak = [m for m in matches if m[1] in ('partial', 'initial') and not m[2]]
    if with_ids:
        chosen = with_ids + exact
        label = "identifiant croisé (" + ', '.join(dict.fromkeys(i for m in with_ids for i in m[2])) + ")"
        if any(not m[1] for m in with_ids):
            label += " — nom divergent, à vérifier"
    elif exact:
        chosen, label = exact, HAL_LEVEL_LABELS['exact']
    elif weak:
        # Variante de nom : on ne rattache que s'il n'y a qu'une personne possible.
        persons = [m for m in weak if m[0]['person_i']]
        if len(persons) > 1:
            row['hal_candidates'] = [m[0] for m in weak]
            row['hal_match'] = "plusieurs variantes de nom possibles (non rattaché)"
            return []
        chosen, label = weak, HAL_LEVEL_LABELS[weak[0][1]]
    else:
        return []
    persons = pick_primary([m[0] for m in chosen if m[0]['person_i']])
    orphan_groups = [m[0] for m in chosen if not m[0]['person_i']]
    if persons:
        row['hal'], row['hal_others'] = persons[0], persons[1:]
        row['hal_orphans'] = orphan_groups
    elif orphan_groups:
        row['hal'], row['hal_orphans'] = orphan_groups[0], orphan_groups[1:]
    row['hal_match'] = label
    return [m[0] for m in chosen]


def _email_on_site(person, site_domains):
    for email in person.get('emails') or []:
        domain = email.lower()
        if any(domain == d or domain.endswith('.' + d) for d in site_domains):
            return email
    return ''


def _resolve_hal_search(row, persons, site_domains):
    """Décision pour une personne cherchée dans tout HAL (hors extraction par structure)."""
    strong = [p for p in persons if p['matched_ids'] and p['name_level']]
    exact_all = [p for p in persons if p['name_level'] == 'exact' and not p['matched_ids']]
    exact = [p for p in exact_all if name_match(row['first'], row['last'], p['name'])]
    row['hal_foreign'] = [p for p in exact_all if p not in exact]
    if strong:
        ordered = pick_primary(strong)
        row['hal'], row['hal_others'] = ordered[0], ordered[1:]
        row['hal_match'] = "tout HAL : identifiant croisé (" + ', '.join(ordered[0]['matched_ids']) + ")"
        return
    on_site = [p for p in exact if _email_on_site(p, site_domains)]
    if len(on_site) == 1:
        row['hal'] = on_site[0]
        row['hal_match'] = f"tout HAL : nom exact et messagerie @{_email_on_site(on_site[0], site_domains)}"
        row['hal_candidates'] = [p for p in exact if p is not on_site[0]]
    elif len(exact) == 1:
        row['hal'] = exact[0]
        row['hal_match'] = "tout HAL : seule personne à ce nom (à vérifier)"
    elif exact:
        row['hal_candidates'] = exact
        row['hal_match'] = f"tout HAL : {len(exact)} homonymes (non rattaché)"
    else:
        weak = [p for p in persons if p['name_level'] in ('partial', 'initial')]
        if weak:
            row['hal_candidates'] = weak
            row['hal_match'] = "tout HAL : variantes de nom seulement (non rattaché)"


def _row_person_for_idref(row):
    hal = row['hal'] or {}
    people = [p for p in [row['hal']] + row['hal_others'] if p]
    main_name = f"{row['first']} {row['last']}".strip()
    alt_names = []
    seen = {frozenset(name_tokens(main_name))}
    for person in people + row['hal_orphans']:
        for name in _distinct_names(person['forms']):
            key = frozenset(name_tokens(name))
            if key and key not in seen and not any(len(t) == 1 for t in key):
                seen.add(key)
                alt_names.append(name)
    orcids = list(dict.fromkeys(row['file_orcids'] + [o for p in people for o in p['orcids']]))
    idhals = list(dict.fromkeys(row['file_idhals'] + [p['idhal'] for p in people if p['idhal']]))
    ppns = list(dict.fromkeys(row['file_ppns'] + list(hal.get('idrefs') or [])))
    return {'first': row['first'], 'last': row['last'], 'alt_names': alt_names[:2],
            'orcids': orcids, 'idhals': idhals, 'ppns': ppns}


def _alerts_and_actions(row):
    idref = row['idref'] or _empty_idref_result()
    hal = row['hal']
    alerts = list(idref.get('_alerts') or [])
    actions = []
    person = hal if hal and hal.get('person_i') else None
    hal_orcids = list(person['orcids']) if person else []
    known_orcids = list(dict.fromkeys(row['file_orcids'] + hal_orcids))
    ppn = idref.get('idref_ppn', '')
    sure = idref.get('idref_status') == 'found' and idref.get('idref_confiance') in ('fort', 'moyen')

    for orcid in known_orcids:
        if not is_valid_orcid(orcid):
            alerts.append(f"ORCID {orcid} invalide (clé de contrôle)")
    if len(hal_orcids) > 1:
        alerts.append("plusieurs ORCID sur la personne HAL : " + ', '.join(hal_orcids))
    for foreign in row.get('hal_foreign') or []:
        alerts.append(f"identité mêlée suspectée : une forme auteur à ce nom est rattachée à la personne HAL {_person_label(foreign)}")
    if row['hal_others']:
        alerts.append("plusieurs personnes HAL pour ce chercheur (doublon à fusionner ?) : "
                      + ' | '.join(_person_label(p) for p in row['hal_others']))
    if person:
        names = [person['name']] + [n for n in _distinct_names(person['forms']) if n != person['name']]
        mixed = heterogeneous_first_names(person['last'] or row['last'], names, person['first'])
        if mixed:
            alerts.append(f"identité mêlée suspectée dans HAL (« {mixed[0]} » / « {mixed[1]} »)")
        if person['idhal'] and idref.get('idref_idhal') and person['idhal'] != idref['idref_idhal']:
            alerts.append(f"IdHAL différents : HAL {person['idhal']} / IdRef {idref['idref_idhal']}")
        declared = [p.upper() for p in person['idrefs']]
        if ppn and declared and ppn.upper() not in declared and not any('fusionné' in a for a in alerts):
            alerts.append(f"IdRef du profil HAL ({', '.join(declared)}) différent de l'IdRef trouvé ({ppn})")

    if idref.get('idref_status') == 'ambiguous':
        actions.append("Choisir parmi les notices IdRef candidates")
    elif idref.get('idref_status') == 'low_confidence':
        actions.append("Vérifier la notice IdRef proposée (nom ou identifiant divergent)")
    if sure:
        if person and ppn.upper() not in [p.upper() for p in person['idrefs']]:
            actions.append(f"Ajouter l'IdRef {ppn} au profil HAL")
        if known_orcids and not idref.get('idref_orcid'):
            actions.append(f"Signaler l'ORCID {known_orcids[0]} à IdRef")
        if person and person['idhal'] and not idref.get('idref_idhal'):
            actions.append(f"Signaler l'IdHAL {person['idhal']} à IdRef")
        if person and idref.get('idref_orcid') and not hal_orcids:
            actions.append(f"Ajouter l'ORCID {idref['idref_orcid']} au profil HAL")
    if person and not person['idhal']:
        actions.append(f"Personne HAL {person['person_i']} sans IdHAL : inviter le chercheur à le créer")
    if hal and not hal.get('person_i'):
        actions.append("Formes auteur HAL sans personne : à rattacher à un profil")
    to_attach = (len(person['orphan_forms']) if person else 0) + sum(len(g['forms']) for g in row['hal_orphans'])
    if person and to_attach:
        actions.append(f"Rattacher {to_attach} forme(s) auteur à la personne HAL")
    return alerts, actions


def _flatten_row(row):
    idref = row['idref'] or _empty_idref_result()
    hal = row['hal'] or {}
    person_forms = list(hal.get('forms') or [])
    to_attach = list(hal.get('orphan_forms') or []) + [f for g in row['hal_orphans'] for f in g['forms']]
    if hal and not hal.get('person_i'):
        to_attach = person_forms + to_attach
        person_forms = []
    alerts, actions = _alerts_and_actions(row)
    out = {'Nom': row['last'], 'Prénom': row['first']}
    out.update(row['extra'])
    out.update({
        'source': row['source'],
        'idref_ppn': idref['idref_ppn'],
        'idref_status': STATUS_LABELS.get(idref['idref_status'], idref['idref_status']),
        'idref_confiance': idref['idref_confiance'],
        'idref_preuves': idref['idref_preuves'],
        'idref_ppn_list': idref['idref_ppn_list'],
        'nb_match': idref['nb_match'],
        'match_info': idref['match_info'],
        'idref_orcid': idref['idref_orcid'],
        'idref_idhal': idref['idref_idhal'],
        'idref_description': idref['idref_description'],
        'HAL_person_i': str(hal.get('person_i') or ''),
        'HAL_idHal_s': hal.get('idhal', ''),
        'HAL_nom': hal.get('name', ''),
        'HAL_valid_s': hal.get('valid', ''),
        'HAL_orcidId_s': '|'.join(hal.get('orcids') or []),
        'HAL_idrefId_s': '|'.join(hal.get('idrefs') or []),
        'HAL_emailDomain_s': '; '.join(hal.get('emails') or []),
        'HAL_nb_docs': str(hal.get('nb_docs') or '') if hal else '',
        'HAL_correspondance': row['hal_match'],
        'HAL_formes': '; '.join(_distinct_names(person_forms)),
        'HAL_formes_a_rattacher': '; '.join(
            f"{f['name']} ({f['docid']}{' — probable, à vérifier' if f.get('probable') else ''})" for f in to_attach),
        'HAL_autres_personnes': ' | '.join(_person_label(p) for p in row['hal_others']),
        'HAL_candidats': ' | '.join(_person_label(p) for p in row['hal_candidates'][:10]),
        'alertes': ' ; '.join(dict.fromkeys(alerts)),
        'actions': ' ; '.join(dict.fromkeys(actions)),
    })
    return out


def run_alignment(file_people=None, struct_ids=None, year_min=2015, year_max=2100, context_text='',
                  search_all_hal=False, site_domains=(), min_birth_year=MIN_BIRTH_YEAR,
                  min_death_year=MIN_DEATH_YEAR, max_workers=8, on_step=None, on_progress=None):
    """
    Chaîne complète. file_people : liste de {'first', 'last', 'orcids', 'ppns', 'idhals', 'context', 'extra'}.
    Renvoie {'rows': [...], 'candidates': [...], 'hal_forms': [...], 'stats': {...}, 'warnings': [...]}.
    """
    def step(message):
        if on_step:
            on_step(message)

    file_people = list(file_people or [])
    struct_ids = parse_struct_ids(struct_ids)
    site_domains = [d.strip().lower().lstrip('@') for d in site_domains if d and d.strip()]
    warnings = []
    stats = {}
    rows = []
    extraction = {'persons': [], 'orphans': [], 'struct_names': {}, 'nb_forms': 0, 'errors': 0}

    # 1. Extraction HAL par structure
    if struct_ids:
        step(f"Extraction des auteurs HAL des structures {', '.join(struct_ids)}...")
        extraction = hal_extract_structure_persons(struct_ids, year_min, year_max, on_progress=on_progress)
        if extraction['errors']:
            warnings.append(f"HAL : {extraction['errors']} lot(s) d'auteurs non récupéré(s) (erreur réseau).")
        stats.update({'hal_forms': extraction['nb_forms'], 'hal_persons': len(extraction['persons']),
                      'hal_orphan_groups': len(extraction['orphans'])})
    hal_entities = extraction['persons'] + extraction['orphans']

    # 2. Rapprochement fichier <-> HAL
    if file_people:
        step("Rapprochement du fichier avec les personnes HAL...")
        index = HalIndex(hal_entities)
        used = set()
        for person in file_people:
            row = _new_row(person.get('first', ''), person.get('last', ''), 'Fichier', person.get('extra'),
                           person, person.get('context', ''))
            if hal_entities:
                chosen = _attach_hal(row, index.match(row['first'], row['last'], row['file_orcids'], row['file_ppns'], row['file_idhals']))
                if chosen:
                    row['source'] = 'Fichier + HAL'
                    used.update(id(e) for e in chosen)
            rows.append(row)
        for entity in hal_entities:
            if id(entity) not in used:
                row = _new_row(entity['first'], entity['last'], 'HAL')
                row['hal'] = entity
                rows.append(row)
    else:
        for entity in hal_entities:
            row = _new_row(entity['first'], entity['last'], 'HAL')
            row['hal'] = entity
            rows.append(row)

    # 3. Recherche dans tout HAL pour les personnes du fichier sans personne HAL
    if search_all_hal:
        targets = [r for r in rows if r['source'].startswith('Fichier') and not (r['hal'] and r['hal'].get('person_i'))]
        if targets:
            step(f"Recherche de {len(targets)} personne(s) dans tout HAL...")
            results = parallel_map(
                lambda r: hal_search_persons(r['first'], r['last'], r['file_orcids'], r['file_ppns'], r['file_idhals']),
                targets, max_workers=min(max_workers, 6), on_progress=on_progress)
            failures = 0
            for row, (persons, error) in zip(targets, results):
                failures += bool(error)
                orphan_before = row['hal'] if row['hal'] and not row['hal'].get('person_i') else None
                row['hal'] = None
                _resolve_hal_search(row, persons, site_domains)
                if orphan_before is not None:
                    if row['hal']:
                        row['hal_orphans'].insert(0, orphan_before)
                    else:
                        row['hal'] = orphan_before
                if row['hal'] and row['source'] == 'Fichier':
                    row['source'] = 'Fichier + HAL'
            if failures:
                warnings.append(f"HAL : {failures} recherche(s) par nom en erreur réseau.")

    # 4. Alignement IdRef
    step(f"Recherche des notices IdRef pour {len(rows)} personne(s)...")
    people = [_row_person_for_idref(r) for r in rows]
    ext_values = [v for p in people for v in p['orcids'] + p['idhals']]
    ext_index = idref_search_by_external_ids(ext_values)
    notices = NoticeCache()
    base_ctx = context_tokens(' '.join([context_text] + list(extraction['struct_names'].values())))
    cache, cache_lock = {}, threading.Lock()

    def _align(item):
        row, person = item
        ctx = list(dict.fromkeys(base_ctx + context_tokens(row.get('context', ''))))
        key = (person['first'], person['last'], tuple(person['alt_names']), tuple(person['orcids']),
               tuple(person['idhals']), tuple(person['ppns']), tuple(ctx))
        with cache_lock:
            if key in cache:
                return cache[key]
        try:
            result = align_idref_person(person, ext_index, notices, ctx, min_birth_year, min_death_year)
        except Exception as exc:  # une personne en erreur ne doit pas interrompre tout le traitement
            result = _empty_idref_result()
            result['idref_status'] = 'error'
            result['_alerts'] = [f"erreur IdRef : {type(exc).__name__}"]
        with cache_lock:
            cache[key] = result
        return result

    for row, result in zip(rows, parallel_map(_align, list(zip(rows, people)), max_workers=max_workers, on_progress=on_progress)):
        row['idref'] = result

    # 5. Homonymes HAL départagés grâce à la notice IdRef trouvée
    for row in rows:
        idref = row['idref']
        if row['hal_candidates'] and not (row['hal'] and row['hal'].get('person_i')) and idref.get('idref_ppn'):
            for candidate in row['hal_candidates']:
                reasons = []
                if idref['idref_ppn'].upper() in [p.upper() for p in candidate['idrefs']]:
                    reasons.append('IdRef')
                if idref.get('idref_orcid') and idref['idref_orcid'].upper() in candidate['orcids']:
                    reasons.append('ORCID')
                if idref.get('idref_idhal') and idref['idref_idhal'] == candidate['idhal']:
                    reasons.append('IdHAL')
                if reasons:
                    if row['hal']:
                        row['hal_orphans'].insert(0, row['hal'])
                    row['hal'] = candidate
                    row['hal_candidates'] = [c for c in row['hal_candidates'] if c is not candidate]
                    row['hal_match'] = "départagé par la notice IdRef (" + ', '.join(reasons) + ")"
                    if idref['idref_confiance'] == 'moyen':
                        # La notice IdRef et la personne HAL se désignent mutuellement : confirmation croisée.
                        idref['idref_confiance'] = 'fort'
                        idref['idref_preuves'] += " ; confirmé par la personne HAL (" + ', '.join(reasons) + ")"
                    if row['source'] == 'Fichier':
                        row['source'] = 'Fichier + HAL'
                    break

    step("Mise en forme des résultats...")
    order = sorted(range(len(rows)), key=lambda i: (normalize(rows[i]['last']), normalize(rows[i]['first'])))
    rows = [rows[i] for i in order]
    flat = [_flatten_row(r) for r in rows]

    candidates = []
    for row in rows:
        idref = row['idref']
        if idref['idref_status'] in ('ambiguous', 'low_confidence') or len(idref['_candidates']) > 1:
            for cand in idref['_candidates']:
                notice = cand.get('notice') or {}
                candidates.append({
                    'Nom': row['last'], 'Prénom': row['first'],
                    'idref_status': STATUS_LABELS.get(idref['idref_status'], idref['idref_status']),
                    'ppn': cand['ppn'], 'url': f"https://www.idref.fr/{cand['ppn']}", 'notice': cand['heading'] or cand['name'],
                    'correspondance_nom': HAL_LEVEL_LABELS.get(cand['name_level'], 'nom divergent'),
                    'identifiants_concordants': ', '.join(cand['matched_ids']),
                    'orcid': (cand.get('orcids') or [''])[0], 'idhal': notice.get('idhal', ''),
                    'notes': '; '.join(notice.get('notes') or []),
                    'rattachements': '; '.join(notice.get('affiliations') or []),
                })

    hal_forms = []
    for entity in hal_entities:
        for attached, forms in ((True, entity['forms']), (False, entity.get('orphan_forms', []))):
            for form in forms:
                hal_forms.append({
                    'HAL_person_i': str(entity['person_i'] or ''), 'HAL_idHal_s': entity['idhal'], 'HAL_nom': entity['name'],
                    'forme': form['name'], 'docid': form['docid'], 'valid_s': form['valid'],
                    'rattachee': 'oui' if attached and entity['person_i'] else 'non',
                })

    statuses = [r['idref']['idref_status'] for r in rows]
    stats.update({
        'rows': len(rows),
        'idref_found': statuses.count('found'),
        'idref_found_strong': sum(1 for r in rows if r['idref']['idref_status'] == 'found' and r['idref']['idref_confiance'] == 'fort'),
        'idref_ambiguous': statuses.count('ambiguous'),
        'idref_low_confidence': statuses.count('low_confidence'),
        'idref_not_found': statuses.count('not_found'),
        'idref_errors': statuses.count('error'),
        'with_alerts': sum(1 for f in flat if f['alertes']),
        'file_with_hal': sum(1 for r in rows if r['source'] == 'Fichier + HAL'),
    })
    if stats['idref_errors']:
        warnings.append(f"IdRef : {stats['idref_errors']} personne(s) en erreur réseau (relancez pour les compléter).")
    return {'rows': flat, 'candidates': candidates, 'hal_forms': hal_forms, 'stats': stats,
            'warnings': warnings, 'struct_names': extraction['struct_names']}
