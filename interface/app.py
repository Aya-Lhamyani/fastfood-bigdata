# FastFood.ma : tableau de bord Streamlit (vue d'ensemble, retards, livreurs, graphe, pipeline)
"""FastFood.ma : tableau de bord des indicateurs Gold.

Les données viennent de lecture.py, qui lit MinIO directement, sans session Spark.
Lancement : streamlit run app.py
"""
import time
from html import escape

import altair as alt
import pandas as pd
import streamlit as st

from lecture import COPIE, compter_flux, historique, infos_copie, lire_delta, lire_parquet

INTERVALLE = 30  # secondes entre deux lectures en mode direct

VERT, ORANGE = "#059669", "#C2410C"
FONCE = "#047857"
ENCRE, GRIS, BORD = "#14261E", "#4F6259", "#D6E2DB"

st.set_page_config(page_title="FastFood.ma", page_icon="🍔", layout="wide")


def charger(fonction, dossier):
    """Données, ou message clair si la table est absente ou MinIO arrêté."""
    try:
        return fonction(dossier)
    except Exception as e:
        if COPIE:
            st.warning(f"La table `{dossier}` manque dans la copie. Relance en_ligne/exporter.py, puis renvoie-la.")
            return None
        st.warning(f"La table `{dossier}` n'est pas lisible. Vérifie que MinIO est démarré "
                   "(`docker compose up -d minio`) et que le notebook correspondant a été exécuté.")
        with st.expander("Détail de l'erreur"):
            st.code(str(e)[:1500])
        return None


# ------------------------------------------------------------------ Mise en forme
def nombre(x, decimales=0):
    """Nombre au format français : 141 418 ou 2,94."""
    return f"{x:,.{decimales}f}".replace(",", "\u202f").replace(".", ",")


def heure(d):
    return f"{pd.Timestamp(d):%d/%m, %H:%M}"


def periode(debut):
    return f"{heure(debut)} à {pd.Timestamp(debut) + pd.Timedelta(minutes=10):%H:%M}"


STYLE = f"""<style>
[data-testid="stMainBlockContainer"] {{ padding: 1.4rem 2.5rem 3rem; max-width: 1320px; }}
[data-testid="stHeader"] {{ background: transparent; }}
[class*="st-key-panneau"] {{ background: #FFFFFF; border: 1px solid {BORD}; border-radius: 12px; padding: .7rem 1.25rem 1rem; }}
[data-testid="stSidebarHeader"] {{ height: 2.2rem; min-height: 0; margin: 0; }}
[data-testid="stSidebar"] hr {{ margin: .6rem 0; }}
.sous-titre {{ color: {GRIS}; margin: -.8rem 0 0; max-width: 95ch; }}
.note {{ color: {GRIS}; font-size: .875rem; line-height: 1.45; margin: 0; max-width: 90ch; }}
.icone {{ font-family: "Material Symbols Rounded"; font-weight: 400; font-style: normal; line-height: 1; white-space: nowrap; overflow: hidden; }}
dl.chiffres {{ display: grid; grid-template-columns: 1.3fr repeat(var(--n), 1fr); gap: 1rem; margin: 0; padding: 0; }}
.chiffres > div {{ position: relative; background: #FFFFFF; border: 1px solid #BFD3C8; border-radius: 12px; padding: .85rem 1.1rem .8rem; min-width: 0; }}
.chiffres dt {{ display: flex; justify-content: space-between; align-items: center; gap: .5rem; color: {GRIS}; font-size: .92rem; font-weight: 400; }}
.chiffres .icone {{ width: 2rem; height: 2rem; flex: none; display: grid; place-items: center; font-size: 1.2rem; border-radius: 8px; background: #E3F2EA; color: {FONCE}; }}
.chiffres dd {{ margin: .25rem 0 0; font-family: Bricolage, sans-serif; font-weight: 700; font-size: 1.65rem; line-height: 1.2; white-space: nowrap; }}
.chiffres small {{ font-family: "Source Sans", sans-serif; font-size: .92rem; font-weight: 400; color: {GRIS}; }}
.chiffres > div:first-child {{ background: {FONCE}; border-color: {FONCE}; color: #FFFFFF; }}
.chiffres.alerte > div:first-child {{ background: {ORANGE}; border-color: {ORANGE}; }}
.chiffres > div:first-child :is(dt, small) {{ color: #FFFFFF; }}
.chiffres > div:first-child dd {{ font-size: 2rem; line-height: 1; }}
.chiffres > div:first-child .icone {{ background: rgba(255,255,255,.18); color: #FFFFFF; }}
.tendance {{ position: absolute; right: 1.1rem; bottom: .85rem; height: 2rem; display: flex; align-items: flex-end; gap: 3px; }}
.tendance i {{ width: 6px; min-height: 2px; border-radius: 2px 2px 0 0; background: rgba(255,255,255,.75); }}
ol.flux {{ display: grid; grid-template-columns: 1fr 2rem 1fr 2rem 1fr 2rem 1fr; align-items: stretch; list-style: none; margin: 0; padding: 0; }}
.flux li {{ margin: 0; background: #FFFFFF; border: 1px solid #BFD3C8; border-radius: 12px; padding: 1rem 1.1rem; }}
.flux li.lien {{ background: none; border: 0; padding: 0; display: grid; place-items: center; color: {VERT}; font-size: 1.5rem; }}
.flux li.or {{ background: {FONCE}; border-color: {FONCE}; color: #FFFFFF; }}
.flux h4 {{ font-family: Bricolage, sans-serif; font-size: 1.1rem; font-weight: 700; margin: 0; padding: 0; display: flex; align-items: center; gap: .5rem; }}
.flux b {{ display: block; font-family: Bricolage, sans-serif; font-size: 1.75rem; font-weight: 700; margin: .5rem 0 .1rem; line-height: 1.15; }}
.flux p {{ margin: 0; font-size: .92rem; line-height: 1.4; color: {GRIS}; }}
.flux li.or p {{ color: #FFFFFF; }}
.cadre-tableau {{ overflow-x: auto; }}
table.donnees {{ width: 100%; border-collapse: collapse; font-size: .93rem; font-variant-numeric: tabular-nums; }}
table.donnees th {{ text-align: left; font-weight: 600; color: {GRIS}; padding: .35rem .6rem; border: 0; border-bottom: 1px solid #B9CBC1; white-space: nowrap; }}
table.donnees td {{ padding: .42rem .6rem; border: 0; border-bottom: 1px solid #E6EEE9; white-space: nowrap; }}
table.donnees tr:last-child td {{ border-bottom: 0; }}
table.donnees .num {{ text-align: right; }}
table.donnees .fort {{ font-weight: 650; }}
table.donnees th:first-child, table.donnees td:first-child {{ padding-left: 0; }}
.copie {{ color: #B5D3C4; font-size: .9rem; margin: 0; }}
.marque {{ display: flex; align-items: center; gap: .7rem; margin-bottom: .9rem; }}
.marque .icone {{ width: 2.7rem; height: 2.7rem; flex: none; display: grid; place-items: center; font-size: 1.6rem; border-radius: 10px; background: #A7E3C4; color: #0B3B2E; }}
.marque strong {{ display: block; font-family: Bricolage, sans-serif; font-weight: 750; font-size: 1.4rem; color: #FFFFFF; line-height: 1.1; }}
.marque small {{ color: #B5D3C4; font-size: .88rem; }}
[data-testid="stSidebar"] [data-testid="stPageLink"] a {{ padding: .45rem .7rem; border-radius: 8px; }}
[data-testid="stSidebar"] [data-testid="stPageLink"] a[aria-current="page"] {{ background: #1B6650; }}
[data-testid="stSidebar"] a:focus-visible, [data-testid="stSidebar"] button:focus-visible {{ outline: 2px solid #A7E3C4; outline-offset: 2px; }}
@media (max-width: 900px) {{
  dl.chiffres {{ grid-template-columns: 1fr 1fr; }}
  .chiffres > div:first-child {{ grid-column: 1 / -1; }}
  ol.flux {{ grid-template-columns: 1fr; }}
  .flux li.lien {{ transform: rotate(90deg); height: 2rem; }}
}}
@media (max-width: 640px) {{ [data-testid="stMainBlockContainer"] {{ padding: 3.2rem 1rem 2rem; }} }}
</style>"""


def entete(titre, texte):
    st.title(titre, anchor=False)
    st.html(f'<p class="sous-titre">{escape(texte)}</p>')


def icone(nom):
    return f'<span class="icone" aria-hidden="true">{nom}</span>'


def chiffres(valeurs, alerte=False, tendance=None):
    """Cartes de chiffres clés : liste de (libellé, valeur, unité, icône). tendance : mini-barres de la 1re carte."""
    blocs = []
    for i, (l, v, u, ic) in enumerate(valeurs):
        barrettes = ""
        if i == 0 and tendance:
            haut = max(tendance) or 1
            barrettes = ('<span class="tendance" aria-hidden="true">'
                         + "".join(f'<i style="height:{100 * t / haut:.0f}%"></i>' for t in tendance) + "</span>")
        blocs.append(f"<div><dt>{escape(l)}{icone(ic)}</dt>"
                     f"<dd>{escape(str(v))} <small>{escape(u)}</small>{barrettes}</dd></div>")
    st.html(f'<dl class="chiffres{" alerte" if alerte else ""}" style="--n:{len(valeurs) - 1}">{"".join(blocs)}</dl>')


def note(texte):
    st.html(f'<p class="note">{escape(texte)}</p>')


def tableau(df, colonnes):
    """Tableau HTML. colonnes : {colonne: (titre, format ou None, classe)}."""
    tete = "".join(f'<th scope="col" class="{c}">{escape(t)}</th>' for t, _, c in colonnes.values())
    lignes = "".join(
        "<tr>" + "".join(f'<td class="{c}">{escape(str(f(l[k]) if f else l[k]))}</td>'
                         for k, (_, f, c) in colonnes.items()) + "</tr>"
        for l in df.to_dict("records"))
    st.html(f'<div class="cadre-tableau"><table class="donnees"><thead><tr>{tete}</tr></thead>'
            f"<tbody>{lignes}</tbody></table></div>")


def panneau(nom, hauteur="content"):
    return st.container(key=f"panneau_{nom}", height=hauteur)


def tracer(graphique, hauteur):
    st.altair_chart(
        graphique.properties(height=hauteur, background="transparent")
        .configure_view(stroke=None)
        .configure_axis(labelFontSize=13, labelColor=ENCRE, labelFont="Source Sans, sans-serif",
                        ticks=False, domain=False, grid=False, title=None, labelPadding=8),
        theme=None, width="stretch")


def barres(df, x, y, decimales=0, suffixe="", couleur=VERT, pas=44, repere=None):
    """Barres horizontales triées, valeur écrite au bout. repere : position d'une ligne verticale."""
    df = df.assign(etiquette=[nombre(v, decimales) + suffixe for v in df[x]])
    echelle = alt.Scale(domain=[0, float(df[x].max() or 1) * (1.05 if repere else 1.22)])
    ordre = df.sort_values(x, ascending=False)[y].tolist()
    base = alt.Chart(df).encode(
        y=alt.Y(f"{y}:N", sort=ordre, axis=alt.Axis(labelLimit=160)),
        x=alt.X(f"{x}:Q", axis=None, scale=echelle),
        tooltip=[alt.Tooltip(f"{y}:N", title=" "), alt.Tooltip("etiquette:N", title="Valeur")])
    barre = base.mark_bar(color=couleur, cornerRadiusEnd=4, size=26 if repere else min(22, pas * .6))
    style = dict(fontSize=13, fontWeight=600, font="Source Sans, sans-serif")
    if repere is None:
        calques = barre + base.mark_text(align="left", dx=7, color=ENCRE, **style).encode(text="etiquette:N")
    else:  # valeurs au début des barres, pour ne pas croiser la ligne de repère
        ligne = alt.Chart(pd.DataFrame({"v": [repere]})).encode(x=alt.X("v:Q", scale=echelle, axis=None))
        calques = (barre + ligne.mark_rule(color=ENCRE, strokeDash=[4, 3], strokeWidth=1.5)
                   + base.mark_text(align="left", dx=9, color="#FFFFFF", **style)
                   .encode(x=alt.XDatum(0, scale=echelle, axis=None), text="etiquette:N"))
    tracer(calques, pas * len(df))


def grille(df, x, decimales=0, choix=None):
    """Villes en lignes, fenêtres de 10 minutes en colonnes, intensité selon la valeur."""
    df = df.assign(
        colonne=[f"{d:%d/%m} {d:%H:%M}" for d in df["debut"]], quand=[periode(d) for d in df["debut"]],
        etiquette=[nombre(v, decimales) for v in df[x]],
        clair=df[x] > df[x].max() * .75,
        opacite=1.0 if choix is None else [1.0 if d == choix else .25 for d in df["debut"]])
    ordre = [f"{d:%d/%m} {d:%H:%M}" for d in sorted(df["debut"].unique())]
    base = alt.Chart(df).encode(
        x=alt.X("colonne:N", sort=ordre, scale=alt.Scale(paddingInner=.06, paddingOuter=0),
                axis=alt.Axis(labelAngle=0, labelExpr="split(datum.label, ' ')", labelColor=GRIS, labelOverlap=True)),
        y=alt.Y("city:N", scale=alt.Scale(paddingInner=.08, paddingOuter=0)),
        opacity=alt.Opacity("opacite:Q", scale=None, legend=None),
        tooltip=[alt.Tooltip("city:N", title="Ville"), alt.Tooltip("quand:N", title="Fenêtre"),
                 alt.Tooltip("etiquette:N", title="Valeur")])
    cases = base.mark_rect(cornerRadius=4).encode(
        color=alt.Color(f"{x}:Q", legend=None, scale=alt.Scale(domainMin=0, range=["#E3F2EA", "#6CC09A", "#065F46"])))
    textes = base.mark_text(fontSize=12.5, font="Source Sans, sans-serif", fontWeight=600).encode(
        text="etiquette:N", color=alt.condition("datum.clair", alt.value("#FFFFFF"), alt.value(ENCRE)))
    tracer(alt.layer(cases, textes).resolve_scale(color="independent"), 244)


# ------------------------------------------------------------------ Page 1 : vue d'ensemble
def page_ensemble():
    gauche, droite = st.columns([3, 1.25], vertical_alignment="bottom")
    with gauche:
        entete("Vue d'ensemble", "Commandes et chiffre d'affaires des quatre villes, par fenêtre de 10 minutes.")
    resultat = charger(lire_delta, "kpi_city_10min")
    if not resultat:
        return
    kpi, _ = resultat
    fenetres = sorted(kpi["debut"].unique(), reverse=True)
    choix = droite.selectbox("Période", [None] + fenetres,
                             format_func=lambda d: "Toutes les fenêtres" if d is None else periode(d))
    selection = kpi if choix is None else kpi[kpi["debut"] == choix]
    villes = selection.groupby("city", as_index=False)[["nb_commandes", "ca_mad"]].sum()
    tete = villes.loc[villes["ca_mad"].idxmax()]
    total = villes["ca_mad"].sum()
    chiffres([("Chiffre d'affaires", nombre(total), "MAD", "payments"),
              ("Commandes créées", nombre(villes["nb_commandes"].sum()), "", "receipt_long"),
              ("Première ville", tete["city"], f"{nombre(100 * tete['ca_mad'] / total if total else 0)} % du CA", "trophy"),
              ("Fenêtres calculées", len(fenetres), "de 10 min", "schedule")],
             tendance=kpi.groupby("debut")["ca_mad"].sum().sort_index().tail(12).tolist())

    noms = {"Commandes": "nb_commandes", "Chiffre d'affaires": "ca_mad"}
    mesure = st.segmented_control("Indicateur affiché", list(noms), default="Commandes", required=True,
                                  label_visibility="collapsed")
    colonne = noms[mesure]
    unite = " (MAD)" if colonne == "ca_mad" else ""
    g, d = st.columns([1.9, 1], gap="small")
    with g, panneau("grille", "stretch"):
        st.subheader(f"{mesure} par fenêtre{unite}", anchor=False)
        visibles = sorted(fenetres)[-12:]
        if choix is not None and choix not in visibles:
            visibles = [f for f in sorted(fenetres) if f <= choix][-12:]
        grille(kpi[kpi["debut"].isin(visibles)], colonne, choix=choix)
        if len(fenetres) > 12:
            note(f"12 fenêtres affichées sur {len(fenetres)}.")
    with d, panneau("villes", "stretch"):
        st.subheader(f"{mesure} par ville{unite}", anchor=False)
        barres(villes, colonne, "city", pas=61)
    note("Une commande est comptée à sa création, son montant à sa livraison. "
         "Une fenêtre apparaît une fois fermée par le watermark de 10 minutes.")
    with st.expander("Voir toutes les valeurs"):
        st.dataframe(kpi.sort_values(["debut", "city"], ascending=[False, True]), hide_index=True,
                     column_order=["debut", "fin", "city", "nb_commandes", "ca_mad"], column_config={
                         "debut": st.column_config.DatetimeColumn("Début", format="DD/MM/YYYY HH:mm"),
                         "fin": st.column_config.DatetimeColumn("Fin", format="DD/MM/YYYY HH:mm"),
                         "city": "Ville", "nb_commandes": "Commandes",
                         "ca_mad": st.column_config.NumberColumn("CA (MAD)", format="%.2f")})


# ------------------------------------------------------------------ Page 2 : annulations
def page_annulations():
    entete("Annulations", "Part des commandes terminées qui ont été annulées, sur des fenêtres glissantes de 10 minutes.")
    resultat = charger(lire_delta, "cancel_rate_sliding")
    if not resultat:
        return
    taux, _ = resultat
    villes = taux.groupby("city", as_index=False)[["annulees", "terminees"]].sum()
    villes = villes[villes["terminees"] > 0]
    if villes.empty:
        st.info("Aucune commande terminée pour le moment. Relance le flux, puis actualise.")
        return
    villes["taux"] = 100 * villes["annulees"] / villes["terminees"]
    moyenne = 100 * villes["annulees"].sum() / villes["terminees"].sum()
    haut, bas = villes.loc[villes["taux"].idxmax()], villes.loc[villes["taux"].idxmin()]
    chiffres([("Taux d'annulation global", nombre(moyenne, 1), "%", "cancel"),
              ("Ville la plus touchée", haut["city"], f"{nombre(haut['taux'], 1)} %", "trending_up"),
              ("Ville la moins touchée", bas["city"], f"{nombre(bas['taux'], 1)} %", "trending_down")], alerte=True)
    g, d = st.columns([1, 1.35], gap="small")
    with g, panneau("taux", "stretch"):
        st.subheader("Taux par ville", anchor=False)
        barres(villes, "taux", "city", 1, " %", ORANGE, pas=58, repere=moyenne)
        note(f"La ligne en pointillés marque le taux global ({nombre(moyenne, 1)} %).")
    with d, panneau("surveiller", "stretch"):
        st.subheader("Fenêtres à surveiller", anchor=False)
        minimum = st.slider("Commandes terminées, au minimum", 1, 50, 10)
        detail = taux[taux["terminees"] >= minimum].nlargest(6, "taux_annulation_pct")
        if detail.empty:
            st.info("Aucune fenêtre n'atteint ce minimum. Baisse la valeur.")
        else:
            tableau(detail, {"debut": ("Fenêtre", periode, ""), "city": ("Ville", None, ""),
                             "annulees": ("Annulées", nombre, "num"), "terminees": ("Terminées", nombre, "num"),
                             "taux_annulation_pct": ("Taux", lambda v: nombre(v, 1) + " %", "num fort")})
    note("Une commande est terminée quand elle est livrée ou annulée. Les fenêtres avancent de 5 minutes : "
         "une même commande compte donc dans deux fenêtres.")


# ------------------------------------------------------------------ Page : retards de livraison
def page_retards():
    entete("Retards", "Temps entre la création d'une commande et sa livraison, calculé sur l'historique.")
    resultat = charger(lire_delta, "delivery_delay")
    if not resultat:
        return
    retards, _ = resultat
    total = retards["livraisons"].sum()
    pct = 100 * retards["en_retard"].sum() / total if total else 0
    moyenne = (retards["duree_moyenne_min"] * retards["livraisons"]).sum() / total if total else 0
    pire = retards.loc[retards["retard_pct"].idxmax()]
    chiffres([("Livraisons en retard", nombre(pct, 1), "%", "schedule"),
              ("Durée moyenne", nombre(moyenne, 1), "min", "timer"),
              ("Ville la plus en retard", pire["city"], f"{nombre(pire['retard_pct'], 1)} %", "trending_up"),
              ("Livraisons analysées", nombre(total), "", "local_shipping")], alerte=True)
    g, d = st.columns(2, gap="small")
    with g, panneau("retard_pct", "stretch"):
        st.subheader("Part des livraisons en retard", anchor=False)
        barres(retards, "retard_pct", "city", 1, " %", ORANGE, pas=58, repere=pct)
        note(f"La ligne en pointillés marque la moyenne ({nombre(pct, 1)} %).")
    with d, panneau("duree", "stretch"):
        st.subheader("Durée moyenne de livraison (min)", anchor=False)
        barres(retards, "duree_moyenne_min", "city", 1, pas=58)
        note("90 % des livraisons durent moins de "
             f"{nombre(retards['duree_p90_min'].max(), 0)} minutes.")
    note("Une livraison est en retard quand elle arrive plus de 40 minutes après la commande.")


# ------------------------------------------------------------------ Page 3 : livreurs
def page_livreurs():
    entete("Livreurs", "Activité et sessions de travail. Une session se ferme après 5 minutes sans événement.")
    resultat = charger(lire_delta, "courier_sessions")
    if not resultat:
        return
    sessions, _ = resultat
    ville = st.segmented_control("Ville", ["Toutes"] + sorted(sessions["city"].unique()), default="Toutes",
                                 required=True, label_visibility="collapsed")
    s = sessions if ville == "Toutes" else sessions[sessions["city"] == ville]
    chiffres([("Livreurs actifs", nombre(s["courier_id"].nunique()), "", "two_wheeler"),
              ("Sessions de travail", nombre(len(s)), "", "work_history"),
              ("Durée moyenne", nombre(s["duree_min"].mean(), 1), "min", "timer"),
              ("Session la plus longue", nombre(s["duree_min"].max(), 1), "min", "hourglass_top")])
    actifs = s.groupby("courier_id", as_index=False)["evenements"].sum().nlargest(8, "evenements")
    g, d = st.columns([1, 1.35], gap="small")
    with g, panneau("actifs", "stretch"):
        st.subheader("Les plus actifs, en événements", anchor=False)
        barres(actifs, "evenements", "courier_id", pas=35)
    with d, panneau("sessions", "stretch"):
        st.subheader("Sessions les plus longues", anchor=False)
        tableau(s.nlargest(7, "duree_min"),
                {"courier_id": ("Livreur", None, "fort"), "city": ("Ville", None, ""),
                 "premier": ("Début", heure, ""), "dernier": ("Fin", lambda v: f"{pd.Timestamp(v):%H:%M}", ""),
                 "evenements": ("Événements", nombre, "num"),
                 "duree_min": ("Durée", lambda v: nombre(v, 1) + " min", "num fort")})


# ------------------------------------------------------------------ Page 4 : graphe
def page_graphe():
    entete("Graphe", "Relations entre clients, commandes, restaurants et livreurs, calculées avec GraphFrames et GraphX.")
    resume = charger(lire_parquet, "city_summary")
    classements = charger(lire_parquet, "rankings") if resume is not None else None
    mesures = charger(lire_parquet, "graphx_metrics") if classements is not None else None
    if mesures is None:
        return
    alertes = classements[classements["z_score"] > 2].sort_values("z_score", ascending=False)
    chiffres([("Commandes analysées", nombre(resume["commandes"].sum()), "", "receipt_long"),
              ("Sommets du graphe", nombre(len(mesures)), "", "hub"),
              ("Composantes", nombre(mesures["component"].nunique()), "connexe" + "s" * (mesures["component"].nunique() > 1), "link"),
              ("À vérifier", nombre(len(alertes)), f"sur {nombre(len(classements))}", "search")])
    g, d = st.columns([1, 1.35], gap="small")
    with g, panneau("pagerank", "stretch"):
        st.subheader("Sommets les plus centraux", anchor=False)
        noms = {"Livreurs": "courier", "Restaurants": "restaurant"}
        typ = st.segmented_control("Type de sommet", list(noms), default="Livreurs", required=True,
                                   label_visibility="collapsed")
        top = mesures[mesures["type"] == noms[typ]].nlargest(6, "pagerank")
        barres(top.assign(nom=top["id"].str.split(":").str[1]), "pagerank", "nom", 1, pas=35)
        note("Score PageRank : plus il est élevé, plus le sommet est central.")
    with d, panneau("concentrations", "stretch"):
        st.subheader("Concentrations à vérifier", anchor=False)
        if alertes.empty:
            st.info("Aucun restaurant ni livreur ne dépasse 2 écarts-types.")
        else:
            types = {"courier": "Livreur", "livreur": "Livreur", "restaurant": "Restaurant"}
            tableau(alertes.head(8).assign(id=alertes["id"].str.split(":").str[1],
                                           type=alertes["type"].map(lambda t: types.get(t, t))),
                    {"id": ("Identifiant", None, "fort"), "type": ("Type", None, ""), "city": ("Ville", None, ""),
                     "commandes": ("Commandes", nombre, "num"),
                     "moyenne_ville": ("Moyenne", lambda v: nombre(v, 1), "num"),
                     "z_score": ("Écart", lambda v: nombre(v, 2), "num fort")})
        note("Écart à la moyenne de la ville, en écarts-types (seuil : 2). Une forte activité invite à vérifier\u00a0; "
             "elle ne prouve ni une fraude ni un retard.")
    motifs = charger(lire_parquet, "motifs")
    if motifs is not None:
        with panneau("reseau"):
            st.subheader("Qui livre pour qui ?", anchor=False)
            ville = st.segmented_control("Ville du réseau", sorted(motifs["city"].dropna().unique()), required=True,
                                         default=sorted(motifs["city"].dropna().unique())[0], label_visibility="collapsed")
            reseau(motifs[motifs["city"] == ville])
            note("Les 6 restaurants et les 6 livreurs les plus actifs de la ville. Plus le trait est épais, plus ils "
                 "partagent de commandes. Clique sur un nom pour isoler ses liens, double-clique pour tout réafficher.")
    with panneau("resume"):
        st.subheader("Résumé par ville", anchor=False)
        tableau(resume.sort_values("city"),
                {"city": ("Ville", None, "fort"), "commandes": ("Commandes", nombre, "num"),
                 "clients": ("Clients", nombre, "num"), "restaurants": ("Restaurants", nombre, "num"),
                 "livreurs": ("Livreurs", nombre, "num"),
                 "annulation_pct": ("Annulations", lambda v: nombre(v, 1) + " %", "num"),
                 "cmd_par_livreur": ("Commandes par livreur", lambda v: nombre(v, 1), "num")})


def reseau(m):
    """Réseau restaurants (à gauche) et livreurs (à droite), reliés par leurs commandes communes."""
    m = m.assign(restaurant=m["restaurant"].str.split(":").str[1], livreur=m["livreur"].str.split(":").str[1],
                 annulee=m["status"].eq("CANCELLED"))
    places = {}
    for cote in ("restaurant", "livreur"):
        compte = m[cote].value_counts().head(6)
        places[cote] = pd.DataFrame({cote: compte.index, "total": compte.values, "y": range(len(compte))})
        places[cote]["texte"] = [f"{n}  ({nombre(t)})" for n, t in zip(compte.index, compte.values)]
    liens = (m.groupby(["restaurant", "livreur"], as_index=False)
             .agg(commandes=("commande", "size"), annulees=("annulee", "sum"))
             .merge(places["restaurant"][["restaurant", "y"]], on="restaurant")
             .merge(places["livreur"][["livreur", "y"]], on="livreur", suffixes=("", "2"))
             .assign(x=0, x2=1))
    choix = alt.selection_point(name="choix", fields=["noeud", "cote"], on="click", clear="dblclick")
    aucun = "(!isValid(choix.noeud) || !isValid(choix.noeud[0]))"
    lie = f"{aucun} || choix.noeud[0] === datum.restaurant || choix.noeud[0] === datum.livreur"
    visible = f"{aucun} || choix.noeud[0] === datum.noeud || choix.cote[0] !== datum.cote"
    ax = alt.X("x:Q", axis=None, scale=alt.Scale(domain=[-.22, 1.22]))
    ay = alt.Y("y:Q", axis=None, scale=alt.Scale(domain=[-.4, 5.4], reverse=True))
    traits = alt.Chart(liens).mark_rule(color=VERT, strokeCap="round").encode(
        x=ax, x2="x2:Q", y=ay, y2="y2:Q",
        strokeWidth=alt.StrokeWidth("commandes:Q", legend=None, scale=alt.Scale(domainMin=0, range=[.5, 9])),
        opacity=alt.condition(lie, alt.value(.5), alt.value(.06)),
        tooltip=[alt.Tooltip("restaurant:N", title="Restaurant"), alt.Tooltip("livreur:N", title="Livreur"),
                 alt.Tooltip("commandes:Q", title="Commandes"), alt.Tooltip("annulees:Q", title="Annulées")])
    noeuds = pd.concat([places[c].rename(columns={c: "noeud"}).assign(cote=c.capitalize(), x=x)
                        for c, x in (("restaurant", 0), ("livreur", 1))])
    base = alt.Chart(noeuds).encode(
        x=ax, y=ay, opacity=alt.condition(visible, alt.value(1), alt.value(.35)),
        tooltip=[alt.Tooltip("noeud:N", title="Nom"), alt.Tooltip("cote:N", title="Type"),
                 alt.Tooltip("total:Q", title="Commandes")])
    points = base.mark_circle(size=230, cursor="pointer").encode(color=alt.Color(
        "cote:N", legend=None, scale=alt.Scale(domain=["Restaurant", "Livreur"], range=[ENCRE, FONCE]))).add_params(choix)
    style = dict(fontSize=13, fontWeight=600, color=ENCRE, font="Source Sans, sans-serif", cursor="pointer")
    noms_r = base.transform_filter("datum.cote === 'Restaurant'").mark_text(align="right", dx=-14, **style)
    noms_l = base.transform_filter("datum.cote === 'Livreur'").mark_text(align="left", dx=14, **style)
    calques = [traits, points, noms_r.encode(text="texte:N"), noms_l.encode(text="texte:N")]
    tracer(alt.layer(*calques), 330)


# ------------------------------------------------------------------ Page 5 : pipeline
TABLES = {"kpi_city_10min": "Commandes et CA par ville", "cancel_rate_sliding": "Taux d'annulation",
          "courier_sessions": "Sessions des livreurs", "delivery_delay": "Retards de livraison"}


def page_pipeline():
    entete("Pipeline", "Le trajet d'une commande, de Kafka jusqu'à ce tableau de bord.")
    bronze = charger(compter_flux, "bronze/orders_raw")
    silver = charger(compter_flux, "silver/orders_clean") if bronze is not None else None
    if silver is None:
        return
    tables = []
    for nom, contenu in TABLES.items():
        resultat = charger(lire_delta, nom)
        if resultat:
            tables.append({"table": nom, "contenu": contenu, "lignes": len(resultat[0]), "version": resultat[1]})
    ecart = bronze - silver
    lien = f'<li class="lien" aria-hidden="true">{icone("arrow_forward")}</li>'
    etapes = [("sensors", "Kafka", "orders", "Topic à 3 partitions, alimenté par le producteur Python"),
              ("inventory_2", "Bronze", nombre(bronze), "messages bruts, gardés tels quels en JSON"),
              ("filter_alt", "Silver", nombre(silver), "événements propres, en Parquet par ville et date"),
              ("table_chart", "Gold", f"{len(tables)} tables", "indicateurs Delta, mis à jour par Spark")]
    blocs = [f'<li class="{"or" if t == "Gold" else ""}"><h4>{icone(i)}{t}</h4><b>{escape(v)}</b><p>{escape(x)}</p></li>'
             for i, t, v, x in etapes]
    st.html(f'<ol class="flux">{lien.join(blocs)}</ol>')
    note(f"Entre Bronze et Silver, {nombre(ecart)} messages sont écartés "
         f"({nombre(100 * ecart / bronze if bronze else 0, 1)} %) : doublons, retards et messages invalides.")
    g, d = st.columns([1.2, 1], gap="small")
    with g, panneau("tables", "stretch"):
        st.subheader("Tables Gold", anchor=False)
        if tables:
            tableau(pd.DataFrame(tables), {"contenu": ("Contenu", None, "fort"), "table": ("Table", None, ""),
                                           "lignes": ("Lignes", nombre, "num"), "version": ("Version", None, "num fort")})
        note("Delta Lake garde chaque écriture comme une nouvelle version de la table.")
    with d, panneau("historique", "stretch"):
        st.subheader("Dernières écritures de kpi_city_10min", anchor=False)
        h = charger(historique, "kpi_city_10min")
        if h is not None:
            tableau(h.head(5), {"version": ("Version", None, "fort"),
                                "date": ("Date", lambda v: "inconnue" if pd.isna(v) else heure(v), ""),
                                "operation": ("Opération", None, "")})


# ------------------------------------------------------------------ Navigation
pages = [st.Page(page_ensemble, title="Vue d'ensemble", icon=":material/space_dashboard:", default=True),
         st.Page(page_annulations, title="Annulations", icon=":material/cancel:", url_path="annulations"),
         st.Page(page_retards, title="Retards", icon=":material/schedule:", url_path="retards"),
         st.Page(page_livreurs, title="Livreurs", icon=":material/two_wheeler:", url_path="livreurs"),
         st.Page(page_graphe, title="Graphe", icon=":material/hub:", url_path="graphe"),
         st.Page(page_pipeline, title="Pipeline", icon=":material/account_tree:", url_path="pipeline")]
page = st.navigation(pages, position="hidden")
st.html(STYLE)



def actualiser():
    st.session_state["derniere_lecture"] = time.time()
    st.cache_data.clear()


@st.fragment(run_every=INTERVALLE)
def suivi_direct():
    """Relit MinIO à intervalle régulier tant que le mode direct est actif."""
    if time.time() - st.session_state.get("derniere_lecture", 0) >= INTERVALLE - 2:
        actualiser()
        st.rerun()


with st.sidebar:
    st.html(f'<div class="marque">{icone("lunch_dining")}<div><strong>FastFood.ma</strong>'
            "<small>Suivi des commandes</small></div></div>")
    for p in pages:
        st.page_link(p, width="stretch")
    st.divider()
    if COPIE:  # version en ligne : données figées à la date de la copie
        st.html(f'<p class="copie">Données enregistrées<br>le {infos_copie()["date"]}</p>')
    else:
        if st.button("Actualiser", icon=":material/refresh:", width="stretch"):
            actualiser()
            st.rerun()
        if st.toggle("Mode direct", help=f"Relit les données toutes les {INTERVALLE} secondes."):
            st.session_state.setdefault("derniere_lecture", time.time())
            suivi_direct()

page.run()
