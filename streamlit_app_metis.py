import streamlit as st
import pandas as pd

# Chaîne de traitement partagée avec les autres versions de c2LabHAL (voir pipeline.py)
from pipeline import openalex_api_key_field, run_and_store, stored_results, render_results
from utils import get_secret

# --- Définition de la liste des laboratoires (spécifique à cette application) ---
labos_list_nantes = [
    {
        "collection": "METIS", "scopus_id": "60105490", "openalex_id": "I4387152714",
        "pubmed_query": "(CAPHI[Affiliation]) OR (\"CENTRE ATLANTIQUE DE PHILOSOPHIE\"[Affiliation]) OR (\"EA 7463\" [Affiliation]) OR (EA7463[Affiliation]) OR (UR7463[Affiliation]) OR (\"UR 7463\"[Affiliation])"
    }
]
labos_df_nantes_global = pd.DataFrame(labos_list_nantes)


# Fonction pour ajouter le menu de navigation (spécifique à cette app)
def add_sidebar_menu():
    st.sidebar.header("À Propos")
    st.sidebar.info(
    """
    **c2LabHAL - Version Nantes Université** :
    Cette version est préconfigurée pour les laboratoires de Nantes Université.
    Sélectionnez un laboratoire dans la liste pour lancer la comparaison de ses publications
    (Scopus, OpenAlex, PubMed) avec sa collection HAL.
    """
)
    st.sidebar.markdown("---")

    st.sidebar.header("Autres applications c2LabHAL")
    st.sidebar.markdown("📖 [c2LabHAL - Application Principale](https://c2labhal.streamlit.app/)")
    st.sidebar.markdown("📄 [c2LabHAL version CSV](https://c2labhal-csv.streamlit.app/)")


    st.sidebar.markdown("---")
    
    st.sidebar.markdown("Présentation du projet :")
    st.sidebar.markdown("[📊 Voir les diapositives](https://slides.com/guillaumegodet/deck-d5bc03#/2)")
    st.sidebar.markdown("Code source :")
    st.sidebar.markdown("[🐙 Voir sur GitHub](https://github.com/GuillaumeGodet/c2labhal)")


def main():
    st.set_page_config(page_title="c2LabHAL - Nantes", layout="wide")
    add_sidebar_menu() 

    st.title("🥎 c2LabHAL - Version Nantes Université")
    st.subheader("Comparez les publications d’un laboratoire de Nantes Université avec sa collection HAL.")

    labo_choisi_nom_nantes = st.selectbox(
        "Choisissez une collection HAL de laboratoire (Nantes Université) :", 
        sorted(labos_df_nantes_global['collection'].unique())
    )

    labo_selectionne_details_nantes = labos_df_nantes_global[labos_df_nantes_global['collection'] == labo_choisi_nom_nantes].iloc[0]
    collection_a_chercher_nantes = labo_selectionne_details_nantes['collection']
    scopus_lab_id_nantes = labo_selectionne_details_nantes.get('scopus_id', '') 
    openalex_institution_id_nantes = labo_selectionne_details_nantes.get('openalex_id', '')
    pubmed_query_labo_nantes = labo_selectionne_details_nantes.get('pubmed_query', '')

    openalex_api_key_input_nantes = ""
    if openalex_institution_id_nantes:
        openalex_api_key_input_nantes = openalex_api_key_field(
            key="nantes_openalex_api_key", has_app_key=bool(get_secret("OPENALEX_API_KEY"))
        )

    col1_dates_nantes, col2_dates_nantes = st.columns(2)
    with col1_dates_nantes:
        start_year_nantes = st.number_input("Année de début", min_value=1900, max_value=2100, value=2020, key="nantes_start_year")
    with col2_dates_nantes:
        end_year_nantes = st.number_input("Année de fin", min_value=1900, max_value=2100, value=pd.Timestamp.now().year, key="nantes_end_year")

    with st.expander("🔧 Options avancées pour les auteurs"):
        fetch_authors_nantes = st.checkbox("🧑‍🔬 Récupérer les auteurs via Crossref (peut ralentir)", value=False, key="nantes_fetch_authors_cb")
        compare_authors_nantes = False
        uploaded_authors_file_nantes = None
        if fetch_authors_nantes:
            compare_authors_nantes = st.checkbox("🔍 Comparer les auteurs avec une liste de chercheurs", value=False, key="nantes_compare_authors_cb")
            if compare_authors_nantes:
                uploaded_authors_file_nantes = st.file_uploader(
                    "📤 Téléversez un fichier CSV de chercheurs (colonnes: 'collection', 'prénom nom')", 
                    type=["csv"], 
                    key="nantes_upload_authors_fu",
                    help="Le fichier CSV doit avoir une colonne 'collection' (code de la collection HAL) et une colonne avec les noms des chercheurs."
                )
    
    if st.button(f"🚀 Lancer la recherche pour {collection_a_chercher_nantes}"):
        if not pubmed_query_labo_nantes:
            st.info(f"Aucune requête PubMed configurée pour {collection_a_chercher_nantes}.")
        # Traitement commun à toutes les versions de c2LabHAL (voir pipeline.py)
        run_and_store(
            collection_a_chercher_nantes, openalex_institution_id_nantes, pubmed_query_labo_nantes,
            scopus_lab_id_nantes, start_year_nantes, end_year_nantes, openalex_api_key_input_nantes,
            fetch_authors_nantes, compare_authors_nantes, uploaded_authors_file_nantes
        )

    # Les résultats restent affichés après un clic sur « Télécharger », tant que le même labo est sélectionné.
    results_nantes = stored_results(collection_a_chercher_nantes)
    if results_nantes:
        render_results(results_nantes, show_charts=False)


if __name__ == "__main__":
    main()
