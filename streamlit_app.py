import pandas as pd
import streamlit as st

# Chaîne de traitement partagée avec les versions Nantes et Metis
from pipeline import openalex_api_key_field, run_and_store, stored_results, render_results
from utils import get_secret


# Fonction pour ajouter le menu de navigation dans la barre latérale (spécifique à cette app)
def add_sidebar_menu():

    st.sidebar.header("À Propos")
    st.sidebar.info(
        """
        **c2LabHAL** est un outil conçu pour aider les laboratoires de recherche à :
        - Comparer leurs listes de publications issues de diverses bases de données (Scopus, OpenAlex, PubMed) avec leur collection HAL.
        - Identifier les publications manquantes ou nécessitant une mise à jour dans HAL.
        - Obtenir des informations sur le statut Open Access (via Unpaywall) et les permissions de dépôt.
        """
    )
    st.sidebar.markdown("---")

    st.sidebar.header("Autres applications c2LabHAL")

    st.sidebar.markdown("📄 [c2LabHAL version CSV](https://c2labhal-csv.streamlit.app/)")
    st.sidebar.markdown("🏛️ [c2LabHAL version Nantes Université](https://c2labhal-nantes.streamlit.app/)")
    st.sidebar.markdown("🔗 [Alignez les identifiants de vos chercheurs (IdRef, IdHAL, ORCID)](https://c2labhal-auteurs.streamlit.app/)")

    st.sidebar.markdown("---")

    st.sidebar.markdown("Présentation du projet :")
    st.sidebar.markdown("[📊 Voir les diapositives](https://slides.com/guillaumegodet/deck-d5bc03#/2)")
    st.sidebar.markdown("Code source :")
    st.sidebar.markdown("[🐙 Voir sur GitHub](https://github.com/GuillaumeGodet/c2labhal)")


# Fonction principale
def main():
    st.set_page_config(page_title="c2LabHAL", layout="wide")
    add_sidebar_menu()

    st.title("🥎 c2LabHAL")
    st.subheader("Comparez les publications d'un labo dans Scopus, OpenAlex et Pubmed avec sa collection HAL")

    collection_a_chercher = st.text_input(
        "Collection HAL",
        value="",
        key="collection_hal",
        help="Saisissez le code de la collection HAL du laboratoire (ex: MIP). Laissez vide pour comparer avec tout HAL (non recommandé, très long)."
    ).strip()

    openalex_institution_id = st.text_input("Identifiant OpenAlex du labo", help="Saisissez l'identifiant du labo dans OpenAlex (ex: i4392021216 pour MIP).").strip()

    openalex_api_key_input = openalex_api_key_field(has_app_key=bool(get_secret("OPENALEX_API_KEY")))

    pubmed_query_input = st.text_input("Requête PubMed", help="Saisissez la requête Pubmed qui rassemble le mieux les publications du labo, par exemple ((MIP[Affiliation]) AND ((mans[Affiliation]) OR (nantes[Affiliation]))) OR (EA 4334[Affiliation]) OR (EA4334[Affiliation]) OR (UR 4334[Affiliation]) OR (UR4334[Affiliation]) OR (Movement Interactions Performance[Affiliation] OR (Motricité Interactions Performance[Affiliation]) OR (mouvement interactions performance[Affiliation])").strip()

    scopus_lab_id = st.text_input("Identifiant Scopus du labo (AF-ID)", help="Saisissez le Scopus Affiliation Identifier (AF-ID) du laboratoire, par exemple 60105638.").strip()

    col1_dates, col2_dates = st.columns(2)
    with col1_dates:
        start_year = st.number_input("Année de début", min_value=1900, max_value=2100, value=2020)
    with col2_dates:
        end_year = st.number_input("Année de fin", min_value=1900, max_value=2100, value=pd.Timestamp.now().year)

    with st.expander("🔧 Options avancées"):
        fetch_authors = st.checkbox("🧑‍🔬 Récupérer les auteurs via Crossref", value=False)
        compare_authors = False
        uploaded_authors_file = None
        if fetch_authors:
            compare_authors = st.checkbox("🔍 Comparer les auteurs Crossref avec ma liste de chercheurs", value=False)
            if compare_authors:
                uploaded_authors_file = st.file_uploader(
                    "📤 Téléversez un fichier CSV avec la liste des chercheurs du labo (colonnes: 'collection', 'prénom nom')",
                    type=["csv"],
                    help="Le fichier CSV doit avoir une colonne 'collection' (code de la collection HAL) et une colonne 'prénom nom' avec les noms des chercheurs."
                )

    if st.button("🚀 Lancer la recherche et la comparaison"):
        if not openalex_institution_id and not pubmed_query_input and not scopus_lab_id:
            st.error("Veuillez configurer au moins une source de données (OpenAlex, PubMed ou Scopus).")
            st.stop()

        run_and_store(
            collection_a_chercher, openalex_institution_id, pubmed_query_input, scopus_lab_id,
            start_year, end_year, openalex_api_key_input,
            fetch_authors, compare_authors, uploaded_authors_file
        )

    results = stored_results()
    if results:
        render_results(results)


if __name__ == "__main__":
    main()
