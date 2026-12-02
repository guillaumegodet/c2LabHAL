import datetime
import re
import unicodedata

import pandas as pd
import streamlit as st

import author_alignment as align
from utils import dataframe_to_xlsx_bytes, XLSX_MIME

st.set_page_config(page_title="Alignement des identifiants chercheurs : IdRef, HAL, ORCID", layout="wide")

RESULTS_STATE_KEY = "c2labhal_auteurs_results"
NONE_OPTION = "(aucune)"


def add_sidebar_menu():
    st.sidebar.header("À propos")
    st.sidebar.info(
        """
        **c2LabHAL - Alignement des identifiants chercheurs**

        À partir d’un annuaire de chercheurs et/ou de structures HAL, cet outil :
        - retrouve la notice IdRef de chaque personne,
        - retrouve sa personne HAL (IdHAL et formes auteur),
        - croise les ORCID, IdRef et IdHAL connus de part et d’autre pour confirmer les correspondances,
        - signale les identifiants manquants ou contradictoires et ce qu’il reste à corriger.
        """
    )
    st.sidebar.markdown("---")
    st.sidebar.header("Autres applications c2LabHAL")
    st.sidebar.markdown("📖 [c2LabHAL - Application Principale](https://c2labhal.streamlit.app/)")
    st.sidebar.markdown("🏛️ [Version Nantes Université](https://c2labhal-nantes.streamlit.app/)")
    st.sidebar.markdown("---")
    st.sidebar.markdown("### Présentation du projet :")
    st.sidebar.markdown("[📊 Voir les diapositives](https://slides.com/guillaumegodet/deck-d5bc03#/2)")
    st.sidebar.markdown("### Code source :")
    st.sidebar.markdown("[🐙 GitHub](https://github.com/GuillaumeGodet/c2labhal)")


def norm_col(name):
    text = unicodedata.normalize("NFD", str(name))
    return "".join(ch for ch in text if unicodedata.category(ch) != "Mn").lower()


def guess_column(columns, keywords, exclude=()):
    for col in columns:
        normalized = norm_col(col)
        if any(k in normalized for k in keywords) and not any(x in normalized for x in exclude):
            return col
    return None


def read_uploaded_file(uploaded_file):
    if uploaded_file.name.lower().endswith(".csv"):
        raw = uploaded_file.getvalue()
        for encoding in ("utf-8-sig", "cp1252"):
            try:
                text = raw.decode(encoding)
                break
            except UnicodeDecodeError:
                continue
        else:
            text = raw.decode("utf-8", errors="ignore")
        # Détection automatique du séparateur (virgule, point-virgule ou tabulation).
        from io import StringIO
        return pd.read_csv(StringIO(text), sep=None, engine="python", dtype=str)
    return pd.read_excel(uploaded_file, dtype=str)


def build_file_people(df, col_last, col_first, col_orcid, col_idref, col_idhal, context_cols):
    people = []
    reserved = {col_last, col_first}
    for record in df.to_dict("records"):
        first = align.clean_text(record.get(col_first))
        last = align.clean_text(record.get(col_last))
        if not first and not last:
            continue
        extra = {c: align.clean_text(v) for c, v in record.items() if c not in reserved and c not in ("Nom", "Prénom")}
        people.append({
            "first": first, "last": last, "extra": extra,
            "orcids": align.extract_orcids(record.get(col_orcid)) if col_orcid else [],
            "ppns": align.extract_ppns(record.get(col_idref)) if col_idref else [],
            "idhals": [h for h in [align.extract_idhal(record.get(col_idhal))] if h] if col_idhal else [],
            "context": " ".join(align.clean_text(record.get(c)) for c in context_cols),
        })
    return people


def csv_bytes(df):
    """CSV séparé par des points-virgules, en UTF-8 avec BOM (ouverture directe dans Excel)."""
    return df.to_csv(index=False, sep=";").encode("utf-8-sig")


def render_results(results):
    stats = results["stats"]
    df = results["df"]

    for warning in results["warnings"]:
        st.warning(warning)

    cols = st.columns(6)
    cols[0].metric("Personnes", stats["rows"])
    cols[1].metric("IdRef trouvés", stats["idref_found"],
                   help=f"dont {stats['idref_found_strong']} confirmés par un identifiant croisé (ORCID, IdHAL, IdRef déclaré)")
    cols[2].metric("Homonymes à arbitrer", stats["idref_ambiguous"])
    cols[3].metric("Variantes à vérifier", stats["idref_low_confidence"])
    cols[4].metric("Sans notice IdRef", stats["idref_not_found"])
    cols[5].metric("Avec alertes", stats["with_alerts"])
    if "hal_persons" in stats:
        st.caption(
            f"HAL : {stats['hal_forms']} formes auteur regroupées en {stats['hal_persons']} personnes, "
            f"plus {stats['hal_orphan_groups']} nom(s) sans personne HAL."
        )

    tab_results, tab_candidates, tab_forms, tab_help = st.tabs(
        ["Résultats", f"Candidats IdRef à arbitrer ({len(results['candidates'])})",
         f"Formes auteur HAL ({len(results['hal_forms'])})", "Lire les résultats"])

    with tab_results:
        filter_choice = st.radio(
            "Afficher",
            ["Tout", "Avec alertes", "Avec actions", "IdRef à arbitrer", "Sans notice IdRef"],
            horizontal=True, key="auteurs_filter")
        view = df
        if filter_choice == "Avec alertes":
            view = df[df["alertes"] != ""]
        elif filter_choice == "Avec actions":
            view = df[df["actions"] != ""]
        elif filter_choice == "IdRef à arbitrer":
            view = df[df["idref_status"].isin([align.STATUS_LABELS["ambiguous"], align.STATUS_LABELS["low_confidence"]])]
        elif filter_choice == "Sans notice IdRef":
            view = df[df["idref_status"] == align.STATUS_LABELS["not_found"]]
        st.caption(f"{len(view)} ligne(s)")
        st.dataframe(view, hide_index=True)

    with tab_candidates:
        if results["candidates"].empty:
            st.info("Aucun cas à arbitrer.")
        else:
            st.caption("Une ligne par notice IdRef candidate, pour les personnes ambiguës ou à vérifier.")
            st.dataframe(results["candidates"], hide_index=True,
                         column_config={"url": st.column_config.LinkColumn("url")})

    with tab_forms:
        if results["hal_forms"].empty:
            st.info("Aucune structure HAL interrogée.")
        else:
            st.caption("Toutes les formes auteur des personnes HAL extraites ; « rattachee = non » : forme à rattacher au profil.")
            st.dataframe(results["hal_forms"], hide_index=True)

    with tab_help:
        st.markdown(
            """
            **Statut IdRef**
            - *trouvé / fort* : la notice porte le même ORCID ou le même IdHAL que la personne, ou c'est l'IdRef déjà déclaré dans HAL (relu et vérifié).
            - *trouvé / moyen* : une seule notice porte exactement ce nom, ou les homonymes ont été départagés (ORCID différent, contexte).
            - *ambigu (homonymes)* : plusieurs notices au nom exact, sans élément pour trancher — voir l'onglet « Candidats IdRef ».
            - *variante de nom à vérifier* : aucun nom exact, seulement des variantes (prénom composé, initiale…), ou identifiant concordant mais nom différent.
            - *non trouvé* : aucune notice de personne à ce nom.

            **HAL** : une ligne correspond à une *personne* HAL (`HAL_person_i`) et non à une forme auteur.
            `HAL_formes` liste ses formes, `HAL_formes_a_rattacher` celles qui portent son nom sans lui être rattachées,
            `HAL_autres_personnes` les autres personnes HAL au même nom (doublons possibles).

            **Alertes** : identifiants contradictoires, notice IdRef fusionnée ou supprimée, doublons, identité mêlée suspectée, ORCID invalide.
            Ce sont des signaux à vérifier, jamais des décisions.

            **Actions** : ce qu'il reste à faire dans HAL ou à signaler à IdRef pour que les identifiants soient alignés.
            """
        )

    col_xlsx, col_csv = st.columns(2)
    col_xlsx.download_button("⬇️ Télécharger en Excel (.xlsx)", results["xlsx"],
                             file_name=f"{results['filename']}.xlsx", mime=XLSX_MIME, key="auteurs_dl_xlsx")
    col_csv.download_button("⬇️ Télécharger en CSV (résultats)", results["csv"],
                            file_name=f"{results['filename']}.csv", mime="text/csv", key="auteurs_dl_csv")


add_sidebar_menu()

st.title("🔗 Alignement des identifiants chercheurs")
st.subheader("Annuaire de chercheurs ↔ IdRef ↔ HAL (IdHAL) ↔ ORCID")
st.caption(
    "Fournissez un fichier de chercheurs, des structures HAL, ou les deux. Pour chaque personne, l'outil cherche "
    "sa notice IdRef et sa personne HAL, vérifie que leurs ORCID, IdRef et IdHAL concordent, "
    "puis liste les alertes et les actions à mener."
)

uploaded_file = st.file_uploader(
    '📄 Fichier auteurs. Doit contenir au moins une colonne "Nom" et une colonne "Prénom"',
    type=["csv", "xlsx"]
)
structure_ids = st.text_input(
    "🏛️ Identifiants de structures HAL (par exemple : 1088607,95668)",
    help="Identifiants HAL des structures dont vous voulez récupérer les auteurs. "
         "Utilisez AuréHAL pour les trouver. Séparez plusieurs identifiants par des virgules."
)

df_file = None
col_nom_choice = col_pre_choice = col_orcid_choice = col_idref_choice = col_idhal_choice = None
context_cols_choice = []
if uploaded_file is not None:
    try:
        df_file = read_uploaded_file(uploaded_file)
    except Exception as e:
        st.error(f"Erreur lors de la lecture du fichier : {e}")
        st.stop()
    if df_file.empty or len(df_file.columns) == 0:
        st.error("Le fichier est vide.")
        st.stop()

    st.write(f"Aperçu du fichier téléversé ({len(df_file)} lignes) :")
    st.dataframe(df_file.head(5), hide_index=True)
    cols = df_file.columns.tolist()

    default_pre = guess_column(cols, ["prenom", "first", "given"]) or (cols[1] if len(cols) > 1 else cols[0])
    default_nom = guess_column(cols, ["nom", "last", "surname", "family"], exclude=["prenom"]) or cols[0]

    col_a, col_b = st.columns(2)
    col_nom_choice = col_a.selectbox("Colonne NOM", options=cols, index=cols.index(default_nom))
    col_pre_choice = col_b.selectbox("Colonne PRÉNOM", options=cols, index=cols.index(default_pre))

    with st.expander("🪪 Identifiants déjà connus dans le fichier (facultatif, améliore beaucoup la fiabilité)", expanded=True):
        st.caption("Un ORCID, un IdRef ou un IdHAL déjà présent dans le fichier permet de retrouver la bonne notice "
                   "sans ambiguïté, même parmi des homonymes.")
        optional = [NONE_OPTION] + cols

        def optional_select(container, label, keywords, exclude=()):
            guess = guess_column(cols, keywords, exclude)
            choice = container.selectbox(label, options=optional, index=optional.index(guess) if guess else 0)
            return None if choice == NONE_OPTION else choice

        c1, c2, c3 = st.columns(3)
        col_orcid_choice = optional_select(c1, "Colonne ORCID", ["orcid"])
        col_idref_choice = optional_select(c2, "Colonne IdRef (PPN)", ["idref", "ppn"])
        col_idhal_choice = optional_select(c3, "Colonne IdHAL", ["idhal", "id_hal", "id hal"])
        context_cols_choice = st.multiselect(
            "Colonnes de contexte (laboratoire, discipline, sujet de thèse…)",
            options=[c for c in cols if c not in (col_nom_choice, col_pre_choice)],
            help="Leur contenu sert à départager des homonymes dans IdRef, en le comparant aux notes et aux sources des notices."
        )

cur = datetime.datetime.now().year
col3, col4 = st.columns(2)
ymin = col3.number_input("Année min HAL", 1900, cur, 2015)
ymax = col4.number_input("Année max HAL", 1900, cur + 5, cur)

with st.expander("🔧 Options avancées"):
    context_text = st.text_input(
        "Mots-clés de contexte communs à toutes les personnes",
        help="Par exemple le nom de l'établissement ou les disciplines du laboratoire. "
             "Ils aident à départager des homonymes dans IdRef. Le nom des structures HAL saisies est ajouté automatiquement."
    )
    search_all_hal = st.checkbox(
        "Chercher dans tout HAL les personnes du fichier absentes des structures",
        value=True,
        help="Pour chaque personne du fichier sans personne HAL dans les structures indiquées (ou si aucune structure "
             "n'est indiquée), cherche une personne HAL par identifiant croisé puis par nom."
    )
    site_domains_text = st.text_input(
        "Domaines de messagerie de votre établissement (ex : univ-nantes.fr, chu-nantes.fr)",
        help="Sert à choisir, parmi des homonymes dans tout HAL, la personne dont le compte utilise l'un de ces domaines."
    )
    col5, col6 = st.columns(2)
    min_birth = col5.number_input("IdRef : année de naissance minimale", 1800, cur, align.MIN_BIRTH_YEAR)
    min_death = col6.number_input("IdRef : année de décès minimale", 1800, cur, align.MIN_DEATH_YEAR)

if st.button("🚀 Lancer l’analyse"):
    file_provided = df_file is not None
    struct_list = align.parse_struct_ids(structure_ids)

    if not file_provided and not struct_list:
        st.warning("Veuillez fournir un fichier ou des identifiants de structures HAL (numériques).")
        st.stop()
    if structure_ids.strip() and not struct_list:
        st.error("Les identifiants de structures HAL doivent être numériques (ex : 1088607,95668).")
        st.stop()

    file_people = []
    if file_provided:
        file_people = build_file_people(df_file, col_nom_choice, col_pre_choice, col_orcid_choice,
                                        col_idref_choice, col_idhal_choice, context_cols_choice)
        if not file_people:
            st.error("Aucune personne lisible dans le fichier : vérifiez les colonnes Nom et Prénom.")
            st.stop()

    st.session_state.pop(RESULTS_STATE_KEY, None)
    status_area = st.empty()
    progress_bar = st.progress(0)
    started = datetime.datetime.now()

    def on_step(message):
        status_area.info(message)
        progress_bar.progress(0)

    def on_progress(done, total):
        if total:
            progress_bar.progress(min(done / total, 1.0))

    try:
        output = align.run_alignment(
            file_people=file_people, struct_ids=struct_list, year_min=ymin, year_max=ymax,
            context_text=context_text, search_all_hal=search_all_hal and file_provided,
            site_domains=re.split(r"[,;\s]+", site_domains_text or ""),
            min_birth_year=int(min_birth), min_death_year=int(min_death),
            on_step=on_step, on_progress=on_progress,
        )
    except Exception as e:
        progress_bar.empty()
        status_area.error(f"Le traitement a échoué : {type(e).__name__} — {e}")
        st.stop()

    progress_bar.empty()
    duration = (datetime.datetime.now() - started).total_seconds()
    status_area.success(f"✅ Analyse terminée en {duration:.0f} s.")

    results_df = pd.DataFrame(output["rows"])
    candidates_df = pd.DataFrame(output["candidates"])
    forms_df = pd.DataFrame(output["hal_forms"])
    mode = "fusion_idref_hal" if file_provided and struct_list else ("idref_only" if file_provided else "hal_idref_structures")
    params = {
        "date": started.strftime("%Y-%m-%d %H:%M:%S"),
        "fichier": uploaded_file.name if file_provided else "",
        "structures": ", ".join(f"{sid} ({output['struct_names'].get(sid, '?')})" for sid in struct_list),
        "year_min": ymin, "year_max": ymax,
        "contexte": context_text, "recherche_tout_HAL": bool(search_all_hal and file_provided),
        "domaines": site_domains_text, "naissance_min": int(min_birth), "deces_min": int(min_death),
    }
    sheets = {"Résultats": results_df}
    if not candidates_df.empty:
        sheets["Candidats IdRef"] = candidates_df
    if not forms_df.empty:
        sheets["Formes auteur HAL"] = forms_df
    sheets["Paramètres"] = pd.DataFrame([params])

    # Les résultats sont gardés en session : ils restent affichés après un téléchargement.
    st.session_state[RESULTS_STATE_KEY] = {
        "df": results_df, "candidates": candidates_df, "hal_forms": forms_df,
        "stats": output["stats"], "warnings": output["warnings"],
        "xlsx": dataframe_to_xlsx_bytes(sheets), "csv": csv_bytes(results_df), "filename": mode,
    }

stored = st.session_state.get(RESULTS_STATE_KEY)
if stored:
    render_results(stored)
