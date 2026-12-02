"""
Chaîne de traitement commune aux applications c2LabHAL (version générale, Nantes Université, Metis) :
récupération des sources, fusion, comparaison avec HAL, enrichissements et affichage des résultats.
"""
import time
from concurrent.futures import ThreadPoolExecutor
from difflib import get_close_matches

import altair as alt
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from utils import (
    get_scopus_data, get_openalex_data, get_pubmed_data, convert_to_dataframe,
    clean_doi, HalCollImporter, merge_duplicates_by_doi, openalex_works_to_df,
    fetch_crossref_authors_parallel, check_df, enrich_w_upw_parallel,
    add_permissions_parallel, deduce_todo, normalize_name, get_initial_form,
    get_secret, OPENALEX_KEY_URL, dataframe_to_csv_bytes, dataframe_to_xlsx_bytes,
    render_download_buttons
)

MAX_ITEMS_PER_SOURCE = 10000
RESULTS_STATE_KEY = "c2labhal_results"


def openalex_api_key_field(key="openalex_api_key_input", has_app_key=False):
    """Champ de saisie de la clé API OpenAlex de l'utilisateur (prioritaire sur celle de l'application)."""
    if has_app_key:
        label = "Clé API OpenAlex (facultatif)"
        intro = (
            "Une clé est déjà configurée pour cette application. Si son quota quotidien est épuisé, "
            "vous pouvez saisir ici votre propre clé. "
        )
    else:
        label = "Clé API OpenAlex (facultatif, recommandé)"
        intro = (
            "Sans clé, OpenAlex ne fournit que les 10 000 premiers résultats et applique un petit quota quotidien "
            "partagé par tous les utilisateurs de cette application : les requêtes peuvent donc être refusées. "
        )
    return st.text_input(
        label, type="password", key=key,
        help=intro + f"Créez gratuitement votre clé sur {OPENALEX_KEY_URL} et collez-la ici. "
                     "Elle sert uniquement à interroger OpenAlex pendant votre session et n'est pas enregistrée."
    ).strip()


def run_and_store(collection, openalex_institution_id, pubmed_query, scopus_lab_id, start_year, end_year,
                  openalex_api_key_input="", fetch_authors=False, compare_authors=False, uploaded_authors_file=None):
    """
    Lance le traitement et garde le résultat en session : sans cela, cliquer sur « Télécharger »
    relance le script et fait disparaître le tableau et les graphiques.
    """
    st.session_state.pop(RESULTS_STATE_KEY, None)
    collection = str(collection or "").strip()
    start_year, end_year = int(start_year), int(end_year)
    # La clé saisie par l'utilisateur est prioritaire sur celle configurée dans les secrets de l'application.
    openalex_api_key = openalex_api_key_input or get_secret("OPENALEX_API_KEY")

    final_df = run_pipeline(
        collection, str(openalex_institution_id or "").strip(), str(pubmed_query or "").strip(),
        str(scopus_lab_id or "").strip(), start_year, end_year, openalex_api_key,
        fetch_authors, compare_authors, uploaded_authors_file
    )
    if final_df is None:
        return None
    filename_coll_part = collection.replace(" ", "_") if collection else "HAL_global"
    results = {
        'collection': collection,
        'df': final_df,
        'csv': dataframe_to_csv_bytes(final_df),
        'xlsx': dataframe_to_xlsx_bytes(final_df),
        'filename': f"c2LabHAL_resultats_{filename_coll_part}_{start_year}-{end_year}",
    }
    st.session_state[RESULTS_STATE_KEY] = results
    return results


def stored_results(collection=None):
    """Résultats du dernier traitement ; si `collection` est fourni, seulement s'ils la concernent."""
    results = st.session_state.get(RESULTS_STATE_KEY)
    if results and collection is not None and results.get('collection') != str(collection).strip():
        return None
    return results


def fetch_openalex_df(institution_id, start_year, end_year, api_key):
    query = f"authorships.institutions.id:{institution_id.strip()},publication_year:{start_year}-{end_year}"
    data = get_openalex_data(query, max_items=MAX_ITEMS_PER_SOURCE, api_key=api_key)
    return openalex_works_to_df(data)


def fetch_pubmed_df(pubmed_query, start_year, end_year):
    full_query = f"({pubmed_query}) AND ({start_year}/01/01[Date - Publication] : {end_year}/12/31[Date - Publication])"
    data = get_pubmed_data(full_query, max_items=MAX_ITEMS_PER_SOURCE)
    return pd.DataFrame(data) if data else pd.DataFrame()


def fetch_scopus_df(scopus_lab_id, start_year, end_year, api_key):
    query = f"AF-ID({scopus_lab_id.strip()}) AND PUBYEAR > {start_year - 1} AND PUBYEAR < {end_year + 1}"
    data = get_scopus_data(api_key, query, max_items=MAX_ITEMS_PER_SOURCE)
    if not data:
        return pd.DataFrame()
    raw_df = convert_to_dataframe(data, 'scopus')
    scopus_cols = ['dc:title', 'prism:doi', 'dc:identifier', 'prism:publicationName', 'prism:coverDate']
    if not set(scopus_cols).issubset(raw_df.columns):
        st.warning("Certaines colonnes attendues sont manquantes dans les données Scopus. Scopus ne sera pas inclus.")
        return pd.DataFrame()
    scopus_df = raw_df[['Data source'] + scopus_cols].copy()
    scopus_df.columns = ['Data source', 'Title', 'doi', 'id', 'Source title', 'Date']
    scopus_df['doi'] = scopus_df['doi'].apply(clean_doi)
    return scopus_df


def format_crossref_authors(author_list):
    if not isinstance(author_list, list) or not author_list:
        return ''
    if any("Erreur" in str(a) or "Timeout" in str(a) for a in author_list):
        return author_list[0]
    return '; '.join(author_list)


def detect_lab_authors(final_df, uploaded_authors_file, collection_code):
    """Ajoute la colonne 'Auteurs_Laboratoire_Détectés' à partir du fichier de chercheurs fourni."""
    try:
        user_authors_df = pd.read_csv(uploaded_authors_file)
        if len(user_authors_df.columns) < 2 or 'collection' not in user_authors_df.columns:
            st.error("Le fichier CSV des chercheurs doit contenir une colonne 'collection' et une deuxième colonne avec 'prénom nom'.")
            return final_df

        author_name_col = user_authors_df.columns[1]
        same_collection = user_authors_df["collection"].astype(str).str.lower() == str(collection_code).lower()
        noms_ref_list = user_authors_df[same_collection][author_name_col].dropna().unique().tolist()
        if not noms_ref_list:
            st.warning(f"Aucun chercheur trouvé pour la collection '{collection_code}' dans le fichier fourni.")
            return final_df

        chercheur_map_norm = {normalize_name(n): n for n in noms_ref_list}
        initial_map_norm = {get_initial_form(normalize_name(n)): n for n in noms_ref_list}
        # Un même auteur revient dans de nombreuses publications : on ne le compare qu'une fois.
        match_cache = {}

        def match_author(author_pub_orig):
            if author_pub_orig in match_cache:
                return match_cache[author_pub_orig]
            author_pub_norm = normalize_name(author_pub_orig)
            found = None
            match_complet = get_close_matches(author_pub_norm, chercheur_map_norm.keys(), n=1, cutoff=0.85)
            if match_complet:
                found = chercheur_map_norm[match_complet[0]]
            else:
                match_initial = get_close_matches(get_initial_form(author_pub_norm), initial_map_norm.keys(), n=1, cutoff=0.9)
                if match_initial:
                    found = initial_map_norm[match_initial[0]]
            match_cache[author_pub_orig] = found
            return found

        def detect_known_authors(authors_crossref_str):
            if pd.isna(authors_crossref_str) or not str(authors_crossref_str).strip() or "Erreur" in authors_crossref_str or "Timeout" in authors_crossref_str:
                return ""
            authors_from_pub = [a.strip() for a in str(authors_crossref_str).split(';') if a.strip()]
            detected = {match_author(a) for a in authors_from_pub}
            detected.discard(None)
            return "; ".join(sorted(detected))

        final_df['Auteurs_Laboratoire_Détectés'] = final_df['Auteurs_Crossref'].apply(detect_known_authors)
        st.success("Comparaison des auteurs avec le fichier terminée.")
    except Exception as e_author_file:
        st.error(f"Erreur lors du traitement du fichier des auteurs : {e_author_file}")
    return final_df


def run_pipeline(collection_a_chercher, openalex_institution_id, pubmed_query_input, scopus_lab_id,
                 start_year, end_year, openalex_api_key, fetch_authors, compare_authors, uploaded_authors_file):
    started_at = time.time()
    progress_bar = st.progress(0)
    progress_text_area = st.empty()

    scopus_api_key_secret = get_secret("SCOPUS_API_KEY")

    scopus_df = pd.DataFrame()
    openalex_df = pd.DataFrame()
    pubmed_df = pd.DataFrame()

    # --- Étape 1 : Récupération des données OpenAlex ---
    if openalex_institution_id:
        with st.spinner("Récupération OpenAlex..."):
            progress_text_area.info("Étape 1/9 : Récupération des données OpenAlex...")
            progress_bar.progress(5)
            openalex_df = fetch_openalex_df(openalex_institution_id, start_year, end_year, openalex_api_key)
            st.success(f"{len(openalex_df)} publications trouvées sur OpenAlex.")
    progress_bar.progress(10)

    # --- Étape 2 : Récupération des données PubMed ---
    if pubmed_query_input:
        with st.spinner("Récupération PubMed..."):
            progress_text_area.info("Étape 2/9 : Récupération des données PubMed...")
            pubmed_df = fetch_pubmed_df(pubmed_query_input, start_year, end_year)
            st.success(f"{len(pubmed_df)} publications trouvées sur PubMed.")
    progress_bar.progress(20)

    # --- Étape 3 : Récupération des données Scopus ---
    if scopus_lab_id and scopus_api_key_secret:
        with st.spinner("Récupération Scopus..."):
            progress_text_area.info("Étape 3/9 : Récupération des données Scopus...")
            scopus_df = fetch_scopus_df(scopus_lab_id, start_year, end_year, scopus_api_key_secret)
            st.success(f"{len(scopus_df)} publications trouvées sur Scopus.")
    elif scopus_lab_id and not scopus_api_key_secret:
        st.warning("L'ID Scopus est fourni mais la clé API Scopus (SCOPUS_API_KEY) n'est pas configurée dans les secrets. Scopus sera ignoré.")
    progress_bar.progress(30)

    # --- Étapes 4 et 5 : Combinaison des données et fusion des doublons ---
    progress_text_area.info("Étapes 4-5/9 : Combinaison des sources et fusion des doublons...")
    combined_df = pd.concat([scopus_df, openalex_df, pubmed_df], ignore_index=True)
    if combined_df.empty:
        st.error("Aucune publication n'a été récupérée depuis OpenAlex, PubMed ou Scopus. Vérifiez vos paramètres.")
        return None

    merged_data = merge_duplicates_by_doi(combined_df)
    st.success(f"{len(merged_data)} publications uniques après fusion.")
    progress_bar.progress(50)

    # --- Étape 6 : Comparaison avec HAL ---
    coll_df = pd.DataFrame()
    if collection_a_chercher:
        with st.spinner(f"Import de la collection HAL '{collection_a_chercher}'..."):
            progress_text_area.info(f"Étape 6a/9 : Import de la collection HAL '{collection_a_chercher}'...")
            coll_df = HalCollImporter(collection_a_chercher, start_year, end_year).import_data()
            if coll_df.empty:
                st.warning(f"La collection HAL '{collection_a_chercher}' est vide ou n'a pas pu être chargée pour les années {start_year}-{end_year}.")
            else:
                st.success(f"{len(coll_df)} notices trouvées dans la collection HAL '{collection_a_chercher}'.")
    else:
        st.info("Aucun code de collection HAL fourni. La comparaison se fera avec l'ensemble de HAL (peut être long et moins précis).")

    progress_text_area.info("Étape 6b/9 : Comparaison avec les données HAL...")
    final_df = check_df(merged_data, coll_df, progress_bar_st=progress_bar, progress_text_st=progress_text_area)
    st.success("Comparaison avec HAL terminée.")

    # --- Étapes 7 et 8 : Unpaywall, permissions de dépôt (oa.works) et auteurs Crossref ---
    # Ces trois services sont indépendants : on les interroge en même temps plutôt que l'un après l'autre.
    with st.spinner("Enrichissement Unpaywall, permissions de dépôt (oa.works)" + (" et auteurs Crossref..." if fetch_authors else "...")):
        progress_text_area.info("Étapes 7-8/9 : Unpaywall et permissions de dépôt...")
        progress_bar.progress(60)
        with ThreadPoolExecutor(max_workers=3) as executor:
            future_upw = executor.submit(enrich_w_upw_parallel, final_df)
            future_permissions = executor.submit(add_permissions_parallel, final_df)
            future_authors = executor.submit(fetch_crossref_authors_parallel, final_df['doi'].tolist()) if fetch_authors else None
            enriched_df = future_upw.result()
            enriched_df['deposit_condition'] = future_permissions.result()['deposit_condition'].values
            authors_results = future_authors.result() if future_authors else None
        final_df = enriched_df
        st.success("Enrichissement Unpaywall et récupération des permissions terminés.")
    progress_bar.progress(80)

    # --- Étape 9 : Déduction des actions et traitement des auteurs ---
    progress_text_area.info("Étape 9/9 : Déduction des actions et traitement des auteurs...")
    final_df['Action'] = final_df.apply(deduce_todo, axis=1)

    if fetch_authors:
        final_df['Auteurs_Crossref'] = [format_crossref_authors(author_list) for author_list in authors_results]
        st.success("Récupération des auteurs terminée.")

        if compare_authors and uploaded_authors_file and collection_a_chercher:
            with st.spinner("Comparaison des auteurs avec le fichier fourni..."):
                final_df = detect_lab_authors(final_df, uploaded_authors_file, collection_a_chercher)
        elif compare_authors and not uploaded_authors_file:
            st.warning("Veuillez téléverser un fichier CSV de chercheurs pour la comparaison des auteurs.")
        elif compare_authors and not collection_a_chercher:
            st.warning("Veuillez spécifier un code de collection HAL pour la comparaison des auteurs.")

    progress_bar.progress(100)
    progress_text_area.success(f"🎉 Traitement terminé en {time.time() - started_at:.0f} secondes.")
    return final_df


def pie_chart(labels, values, title, colors=None):
    marker = dict(colors=colors) if colors else None
    fig = go.Figure(data=[go.Pie(labels=labels, values=values, marker=marker, hole=.3)])
    fig.update_layout(title_text=title)
    st.plotly_chart(fig)


def render_charts(final_df):
    st.header("📊 Visualisations des données")

    if not {'Action', 'oa_status', 'Date'} <= set(final_df.columns):
        st.warning("Les colonnes nécessaires pour les visualisations (Action, oa_status, Date) sont manquantes.")
        return

    # --- Graphique 1 : Évolution du nombre de publications par année ---
    st.subheader("Nombre de publications par année")
    # Après fusion de plusieurs sources, la date peut valoir « 2025-08-25|2025-08-27 » : on garde la première.
    first_dates = final_df['Date'].astype(str).str.split('|').str[0]
    years = pd.to_datetime(first_dates, errors='coerce').dt.year.dropna().astype(int)
    publications_by_year = years.value_counts().sort_index().rename_axis('Year').reset_index(name='Count')
    if not publications_by_year.empty:
        chart_year = alt.Chart(publications_by_year).mark_bar().encode(
            x=alt.X('Year:O', title='Année'),
            y=alt.Y('Count:Q', title='Nombre de publications'),
            tooltip=[
                alt.Tooltip('Year:O', title='Année'),
                alt.Tooltip('Count:Q', title='Nombre de publications')
            ]
        ).properties(title='Évolution du nombre de publications par année')
        st.altair_chart(chart_year)
    else:
        st.warning("Pas de données de publication par année pour la visualisation.")

    # --- Graphique 2 : Répartition des publications par statut OA (Unpaywall) ---
    st.subheader("Répartition par statut Open Access")
    oa_status_counts = final_df['oa_status'].replace('', pd.NA).dropna().value_counts()
    if not oa_status_counts.empty:
        color_map = {'closed': 'black', 'green': 'green', 'bronze': 'saddlebrown', 'gold': 'gold', 'hybrid': 'gray'}
        colors = [color_map.get(str(status).lower(), 'lightgray') for status in oa_status_counts.index]
        pie_chart(oa_status_counts.index, oa_status_counts.values, 'Répartition par statut Open Access', colors)
    else:
        st.warning("Pas de données de statut Open Access pour la visualisation.")

    # --- Graphique 3 : Répartition par Statut_HAL ---
    st.subheader("Répartition par Statut HAL")
    if 'Statut_HAL' in final_df.columns:
        statut_hal_counts = final_df['Statut_HAL'].fillna('Statut Inconnu').value_counts()
        pie_chart(statut_hal_counts.index, statut_hal_counts.values, 'Répartition par Statut HAL')
    else:
        st.warning("La colonne 'Statut_HAL' n'est pas trouvée dans les données.")

    # --- Graphique 4 : Répartition par type de dépôt HAL ---
    st.subheader("Répartition par type de dépôt HAL")
    if 'type_dépôt_si_trouvé' in final_df.columns:
        nom_map = {'file': 'Fichier', 'notice': 'Notice', 'annex': 'Annexe'}
        depot_types = final_df['type_dépôt_si_trouvé'].replace('', pd.NA).replace(nom_map).fillna('Absent de HAL')
        depot_counts = depot_types.value_counts()
        pie_chart(depot_counts.index, depot_counts.values, 'Statut des dépôts dans HAL')
    else:
        st.warning("Pas de données sur le statut de dépôt HAL pour la visualisation.")


def render_results(results, show_charts=True):
    final_df = results['df']
    st.dataframe(final_df)

    if final_df.empty:
        return

    render_download_buttons(results['csv'], results['xlsx'], results['filename'])
    st.info("""
    **Le fichier .xlsx s'ouvre directement dans Excel ou LibreOffice. Si vous préférez le .csv et rencontrez un problème de lecture dans Excel :**
    Utilisez l'assistant d'importation de texte d'Excel.
    - **Ouvrez Excel** et créez une nouvelle feuille de calcul vierge.
    - Allez dans l'onglet **Données** (Data).
    - Dans le groupe **Obtenir et transformer des données** (Get & Transform Data), cliquez sur **À partir d'un fichier texte/CSV** (From Text/CSV).
    - Sélectionnez le fichier CSV que vous avez téléchargé et cliquez sur **Importer**.

    Une fenêtre d'aperçu s'ouvrira. Assurez-vous que les paramètres sont corrects :
    - **Origine du fichier** (File Origin) ou **Encodage** : Sélectionnez **`65001 : Unicode (UTF-8)`**.
    - **Séparateur** (Delimiter) : Assurez-vous que **`Virgule`** (Comma) est sélectionné.
    - Cliquez sur **Charger** (Load). Excel importera les données correctement, avec les colonnes bien séparées et les caractères spéciaux affichés sans problème.
    """)

    if show_charts:
        render_charts(final_df)
