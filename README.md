# c2LabHAL

c2LabHAL est un ensemble d'applications [Streamlit](https://streamlit.io/) destinées aux personnes qui gèrent les collections HAL de laboratoires. Elles répondent à deux besoins :

- **repérer les publications d'un laboratoire absentes de sa collection HAL**, ou présentes sans texte intégral ;
- **aligner les identifiants des chercheurs** (IdRef, IdHAL, ORCID) et signaler ceux qui manquent ou se contredisent.

[Voir une présentation du projet](https://slides.com/guillaumegodet/deck-d5bc03)

## Les applications

| Application | En ligne | Fichier | À quoi elle sert |
|---|---|---|---|
| **c2LabHAL** | [c2labhal.streamlit.app](https://c2labhal.streamlit.app/) | `streamlit_app.py` | Compare les publications d'un laboratoire dans Scopus, OpenAlex et PubMed avec sa collection HAL. |
| **c2LabHAL – version CSV** | [c2labhal-csv.streamlit.app](https://c2labhal-csv.streamlit.app/) | `streamlit_app_csv.py` | Même comparaison à partir de votre propre liste de publications (fichier CSV avec une colonne `doi` et/ou une colonne `Title`). |
| **c2LabHAL – Nantes Université** | [c2labhal-nantes.streamlit.app](https://c2labhal-nantes.streamlit.app/) | `streamlit_app_nantes.py` | Version préconfigurée : on choisit un laboratoire de Nantes Université dans une liste, ses identifiants sont déjà renseignés. |
| **Alignement des identifiants chercheurs** | [c2labhal-auteurs.streamlit.app](https://c2labhal-auteurs.streamlit.app/) | `idref_hal_alignment2.py` | À partir d'un annuaire de chercheurs et/ou de structures HAL, retrouve les notices IdRef et les personnes HAL, et croise IdRef, IdHAL et ORCID. |

Le dépôt contient aussi des applications secondaires, à lancer localement :

| Fichier | À quoi elle sert |
|---|---|
| `streamlit_app_metis.py` | Variante de la version Nantes limitée à une collection (modèle pour préconfigurer un autre laboratoire). |
| `streamlit_app_recherche-idref.py` | Recherche simple des notices IdRef d'une liste de chercheurs. |
| `ExtracteurAuteursHAL.py` | Extraction des formes auteur HAL d'une collection sur une période, avec export CSV. |
| `idref_hal_alignment.py` | Première version de l'alignement IdRef ↔ HAL, conservée pour référence et remplacée par `idref_hal_alignment2.py`. |

## Comparer les publications d'un laboratoire avec HAL

Les versions principale, CSV et Nantes partagent le même traitement :

1. **Récupération des publications** dans OpenAlex, PubMed et Scopus (ou lecture du fichier CSV).
2. **Fusion des doublons** entre sources, par DOI.
3. **Comparaison avec HAL** : par DOI, puis par titre exact ou approchant, d'abord dans la collection du laboratoire puis dans tout HAL. Cette étape reprend le [hal_collection_checker](https://gitlab.com/hbretel/hal_collection_checker) d'Henri Bretel.
4. **Statut d'accès ouvert** de chaque publication via Unpaywall.
5. **Conditions de dépôt** (version autorisée, licence, embargo) via l'API permissions d'OA.Works.
6. **Action suggérée** pour chaque publication : créer la notice, ajouter le fichier, vérifier l'affiliation, etc.
7. En option, **récupération des auteurs** via Crossref et repérage de ceux qui figurent dans une liste de chercheurs du laboratoire.

Les résultats s'affichent dans un tableau, accompagné de graphiques dans la version principale, et se téléchargent en **Excel (.xlsx)** ou en **CSV**.

### Ce qu'il faut avoir sous la main

- le code de la **collection HAL** du laboratoire ;
- l'**identifiant OpenAlex** du laboratoire (par exemple `i4392021216`) ;
- une **requête PubMed** qui rassemble au mieux ses publications ;
- si votre établissement est abonné à Scopus, l'**identifiant Scopus** du laboratoire (AF-ID).

### Clé API OpenAlex

Sans clé, OpenAlex ne renvoie que les 10 000 premiers résultats d'une requête et applique un petit quota quotidien, partagé entre tous les utilisateurs d'une même adresse IP. Sur les applications en ligne, ce quota peut donc être épuisé.

Chaque utilisateur peut créer une clé gratuite sur [openalex.org/settings/api-key](https://openalex.org/settings/api-key) et la coller dans le champ « Clé API OpenAlex » de l'application. Elle sert uniquement pendant la session et n'est pas enregistrée.

## Aligner les identifiants des chercheurs

L'application d'alignement accepte un fichier de chercheurs (CSV ou Excel, avec au moins un nom et un prénom), des identifiants de structures HAL, ou les deux. Pour chaque personne, elle :

- cherche sa **notice IdRef** ;
- cherche sa **personne HAL**, avec son IdHAL et toutes ses formes auteur ;
- **croise les identifiants** : une notice IdRef qui porte le même ORCID ou le même IdHAL que la personne est retenue même parmi des homonymes ;
- laisse en **« ambigu »** les homonymes qu'aucun élément ne permet de départager, avec la liste des notices candidates ;
- signale des **alertes** : identifiants contradictoires, notice IdRef fusionnée ou supprimée, doublons, identité mêlée suspectée, ORCID invalide ;
- propose des **actions** : ajouter l'IdRef au profil HAL, signaler un ORCID ou un IdHAL à IdRef, rattacher des formes auteur.

Si le fichier contient déjà des colonnes ORCID, IdRef ou IdHAL, elles sont utilisées pour fiabiliser les correspondances. L'export Excel comporte une feuille de résultats, une feuille des candidats IdRef à arbitrer et une feuille des formes auteur HAL.

## Installation locale

1. **Cloner le dépôt**
   ```
   git clone https://github.com/guillaumegodet/c2LabHAL.git
   cd c2LabHAL
   ```
2. **Créer un environnement virtuel** (recommandé)
   ```
   python -m venv venv
   source venv/bin/activate  # sous Windows : venv\Scripts\activate
   ```
3. **Installer les dépendances**
   ```
   pip install -r requirements.txt
   ```
4. **Lancer une application**, en indiquant son fichier
   ```
   streamlit run streamlit_app.py
   ```
   Par exemple `streamlit run idref_hal_alignment2.py` pour l'alignement des identifiants.

### Clés API (facultatif)

Les clés se déclarent dans un fichier `.streamlit/secrets.toml` à la racine du dépôt, ou dans les « Secrets » de l'application sur Streamlit Cloud. Aucune n'est obligatoire.

```toml
SCOPUS_API_KEY = "..."    # nécessaire pour interroger Scopus (https://dev.elsevier.com/)
OPENALEX_API_KEY = "..."  # clé par défaut de l'application, si l'utilisateur n'en saisit pas
PUBMED_API_KEY = "..."    # clé NCBI, accélère la récupération PubMed
```

Ce fichier ne doit pas être versionné.

## Organisation du code

| Fichier | Rôle |
|---|---|
| `utils.py` | Accès aux API (OpenAlex, PubMed, Scopus, HAL, Unpaywall, OA.Works, Crossref), comparaison avec HAL, déduction des actions, exports Excel et CSV. |
| `pipeline.py` | Enchaînement des étapes et affichage des résultats, partagé par les versions principale, Nantes et Metis. |
| `author_alignment.py` | Moteur d'alignement IdRef, HAL et ORCID, indépendant de Streamlit. |
| `pydref.py` | Client IdRef utilisé par `streamlit_app_recherche-idref.py` et `idref_hal_alignment.py`. |

## Contributions

Les contributions sont les bienvenues :

1. Forkez le dépôt.
2. Créez une branche pour votre fonctionnalité (`git checkout -b feature/ma-fonctionnalite`).
3. Commitez vos modifications (`git commit -m 'Ajout de ma fonctionnalité'`).
4. Poussez la branche (`git push origin feature/ma-fonctionnalite`).
5. Ouvrez une Pull Request.

## Licence

Ce projet est sous licence MIT. Voir le fichier [LICENSE](LICENSE.md).
