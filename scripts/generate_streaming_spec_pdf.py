"""
Professional PDF Generator for the Big Data Streaming Cahier des Charges.
Uses ReportLab to produce a publication-quality specification document.
"""

from datetime import datetime
from pathlib import Path
import sys

# Ensure project root is in path
PROJECT_ROOT = Path(__file__).resolve().parents[1]

from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import cm, mm
from reportlab.pdfgen import canvas
from reportlab.platypus import (
    HRFlowable,
    KeepTogether,
    PageBreak,
    Paragraph,
    SimpleDocTemplate,
    Spacer,
    Table,
    TableStyle,
)


class NumberedCanvas(canvas.Canvas):
    """Two-pass canvas to dynamically compute and print total page numbers."""
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._saved_page_states = []

    def showPage(self):
        self._saved_page_states.append(dict(self.__dict__))
        self._startPage()

    def save(self):
        num_pages = len(self._saved_page_states)
        for state in self._saved_page_states:
            self.__dict__.update(state)
            self.draw_page_decorations(num_pages)
            super().showPage()
        super().save()

    def draw_page_decorations(self, total_pages):
        self.saveState()
        self.setFont("Helvetica", 8)
        self.setFillColor(colors.HexColor("#718096"))

        # Do not print header/footer on cover page
        if self._pageNumber > 1:
            # Header
            self.drawString(2.0 * cm, 28.2 * cm, "E-COMMERCE DATA PLATFORM — CAHIER DES CHARGES STREAMING BIG DATA")
            self.setStrokeColor(colors.HexColor("#CBD5E0"))
            self.setLineWidth(0.5)
            self.line(2.0 * cm, 28.0 * cm, 19.0 * cm, 28.0 * cm)

            # Footer
            self.line(2.0 * cm, 1.8 * cm, 19.0 * cm, 1.8 * cm)
            page_text = f"Page {self._pageNumber} sur {total_pages}"
            self.drawRightString(19.0 * cm, 1.3 * cm, page_text)
            self.drawString(2.0 * cm, 1.3 * cm, "Projet E-Commerce Big Data & Streaming — PySpark Structured Streaming & Kafka")

        self.restoreState()


def build_cahier_des_charges_pdf(output_pdf_path: Path):
    """Build the comprehensive Cahier des Charges PDF."""
    output_pdf_path.parent.mkdir(parents=True, exist_ok=True)
    doc = SimpleDocTemplate(
        str(output_pdf_path),
        pagesize=A4,
        leftMargin=2.0 * cm,
        rightMargin=2.0 * cm,
        topMargin=2.2 * cm,
        bottomMargin=2.2 * cm,
    )

    styles = getSampleStyleSheet()

    # Custom Color Palette
    PRIMARY = colors.HexColor("#1A365D")    # Dark Navy
    SECONDARY = colors.HexColor("#2B6CB0")  # Blue Accent
    DARK_TEXT = colors.HexColor("#2D3748")  # Charcoal
    LIGHT_BG = colors.HexColor("#F7FAFC")   # Soft Grey
    BORDER_COL = colors.HexColor("#E2E8F0") # Border line
    SUCCESS = colors.HexColor("#2F855A")    # Green

    # Typography Styles
    title_style = ParagraphStyle(
        "CoverTitle",
        parent=styles["Normal"],
        fontName="Helvetica-Bold",
        fontSize=24,
        leading=30,
        textColor=PRIMARY,
        alignment=0,
    )
    subtitle_style = ParagraphStyle(
        "CoverSubtitle",
        parent=styles["Normal"],
        fontName="Helvetica",
        fontSize=13,
        leading=18,
        textColor=SECONDARY,
        alignment=0,
    )
    h1_style = ParagraphStyle(
        "SectionH1",
        parent=styles["Normal"],
        fontName="Helvetica-Bold",
        fontSize=15,
        leading=20,
        textColor=PRIMARY,
        spaceBefore=14,
        spaceAfter=6,
        keepWithNext=True,
    )
    h2_style = ParagraphStyle(
        "SectionH2",
        parent=styles["Normal"],
        fontName="Helvetica-Bold",
        fontSize=11,
        leading=15,
        textColor=SECONDARY,
        spaceBefore=10,
        spaceAfter=4,
        keepWithNext=True,
    )
    body_style = ParagraphStyle(
        "BodyDark",
        parent=styles["Normal"],
        fontName="Helvetica",
        fontSize=9.5,
        leading=14,
        textColor=DARK_TEXT,
        spaceAfter=6,
    )
    bullet_style = ParagraphStyle(
        "BulletText",
        parent=styles["Normal"],
        fontName="Helvetica",
        fontSize=9,
        leading=13,
        textColor=DARK_TEXT,
        leftIndent=15,
        spaceAfter=3,
    )
    callout_style = ParagraphStyle(
        "Callout",
        parent=styles["Normal"],
        fontName="Helvetica-Oblique",
        fontSize=9,
        leading=13,
        textColor=PRIMARY,
    )
    table_cell = ParagraphStyle(
        "TableCell",
        parent=styles["Normal"],
        fontName="Helvetica",
        fontSize=8.5,
        leading=11.5,
        textColor=DARK_TEXT,
    )
    table_cell_bold = ParagraphStyle(
        "TableCellBold",
        parent=styles["Normal"],
        fontName="Helvetica-Bold",
        fontSize=8.5,
        leading=11.5,
        textColor=PRIMARY,
    )
    table_header = ParagraphStyle(
        "TableHeader",
        parent=styles["Normal"],
        fontName="Helvetica-Bold",
        fontSize=8.5,
        leading=11.5,
        textColor=colors.white,
    )

    story = []

    # =========================================================================
    # COVER / HEADER BLOCK
    # =========================================================================
    story.append(Spacer(1, 20))
    story.append(Paragraph("CAHIER DES CHARGES TECHNIQUE & FONCTIONNEL", subtitle_style))
    story.append(Spacer(1, 4))
    story.append(Paragraph("Extension Streaming Big Data avec Apache PySpark & Kafka", title_style))
    story.append(Spacer(1, 8))
    story.append(Paragraph("Projet : E-Commerce Data Engineering Platform — Pipeline Hybride Lambda / Medallion", body_style))
    story.append(Spacer(1, 10))
    story.append(HRFlowable(width="100%", thickness=3, color=SECONDARY, spaceBefore=0, spaceAfter=15))

    # Meta Table
    meta_data = [
        [Paragraph("<b>Projet :</b>", table_cell), Paragraph("E-Commerce Data Engineering Platform", table_cell),
         Paragraph("<b>Date :</b>", table_cell), Paragraph(datetime.now().strftime("%d/%m/%Y"), table_cell)],
        [Paragraph("<b>Technologie Cœur :</b>", table_cell), Paragraph("PySpark Structured Streaming & Kafka (KRaft)", table_cell),
         Paragraph("<b>Version :</b>", table_cell), Paragraph("2.0.0 (Release Streaming)", table_cell)],
        [Paragraph("<b>Auteur / Rôle :</b>", table_cell), Paragraph("Data Engineer — Mastère / Cycle Ingénieur", table_cell),
         Paragraph("<b>Statut :</b>", table_cell), Paragraph("Validé & Prêt pour Évaluation", table_cell)],
    ]
    meta_table = Table(meta_data, colWidths=[3.2 * cm, 6.0 * cm, 2.5 * cm, 5.3 * cm])
    meta_table.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, -1), LIGHT_BG),
        ("BOX", (0, 0), (-1, -1), 0.5, BORDER_COL),
        ("INNERGRID", (0, 0), (-1, -1), 0.5, BORDER_COL),
        ("TOPPADDING", (0, 0), (-1, -1), 5),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 5),
    ]))
    story.append(meta_table)
    story.append(Spacer(1, 15))

    # Executive Summary Box
    summary_html = (
        "<b>Résumé Exécutif :</b> Ce document formalise les exigences pour l'ajout d'une composante de "
        "traitement de données massives en temps réel (<i>Big Data Streaming</i>) au sein de la plateforme "
        "e-commerce. Il spécifie l'architecture d'ingestion événementielle continue, la validation stricte "
        "sans inférence de schéma, la jointure dynamique stream-static avec le catalogue produits, "
        "les agrégations par fenêtres temporelles (<i>tumbling & sliding windows</i>) avec gestion du retard "
        "(<i>watermarking</i>), et l'écriture multi-sink (Data Lake Parquet & Table Relationnelle temps réel)."
    )
    summary_table = Table([[Paragraph(summary_html, callout_style)]], colWidths=[17.0 * cm])
    summary_table.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, -1), colors.HexColor("#EBF8FF")),
        ("BOX", (0, 0), (-1, -1), 1, colors.HexColor("#3182CE")),
        ("LEFTPADDING", (0, 0), (-1, -1), 12),
        ("RIGHTPADDING", (0, 0), (-1, -1), 12),
        ("TOPPADDING", (0, 0), (-1, -1), 8),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 8),
    ]))
    story.append(summary_table)
    story.append(Spacer(1, 15))

    # =========================================================================
    # SECTION 1: CONTEXTE ET PROBLÉMATIQUE MÉTIER
    # =========================================================================
    story.append(Paragraph("1. Contexte & Problématique Métier", h1_style))
    story.append(HRFlowable(width="100%", thickness=1, color=BORDER_COL, spaceBefore=0, spaceAfter=8))
    story.append(Paragraph(
        "Dans l'écosystème e-commerce moderne, les pipelines batch quotidiens (T+1) ne suffisent plus à capturer "
        "la valeur des interactions clients en direct. L'expérience d'achat requiert une visibilité instantanée sur :",
        body_style
    ))
    story.append(Paragraph("• <b>Le Clickstream & Parcours d'achat :</b> navigation, clics produits, recherches, ajouts et retraits du panier.", bullet_style))
    story.append(Paragraph("• <b>La Détection des Frictions en direct :</b> alertes sur les pics d'abandons de panier ou erreurs de paiement.", bullet_style))
    story.append(Paragraph("• <b>La Veille Produits en Temps Réel :</b> identification immédiate des articles viraux (<i>trending items</i>) pour optimiser l'approvisionnement et le pricing dynamique.", bullet_style))
    story.append(Spacer(1, 6))

    # =========================================================================
    # SECTION 2: OBJECTIFS PÉDAGOGIQUES ET TECHNIQUES
    # =========================================================================
    story.append(Paragraph("2. Objectifs Pédagogiques & Compétences Big Data Visées", h1_style))
    story.append(HRFlowable(width="100%", thickness=1, color=BORDER_COL, spaceBefore=0, spaceAfter=8))

    comp_data = [
        [Paragraph("Thématique Big Data", table_header), Paragraph("Compétence Technique Implémentée", table_header), Paragraph("Validation Académique", table_header)],
        [Paragraph("<b>Moteur de Streaming</b>", table_cell_bold), Paragraph("PySpark Structured Streaming (moteur déclaratif micro-batch basse latence)", table_cell), Paragraph("Maîtrise de l'API Dataset/DataFrame streaming", table_cell)],
        [Paragraph("<b>Courtier de Messages</b>", table_cell_bold), Paragraph("Apache Kafka 3.7 en mode KRaft (cluster moderne sans ZooKeeper)", table_cell), Paragraph("Gestion des topics, partitions et offsets", table_cell)],
        [Paragraph("<b>Gestion du Temps Événement</b>", table_cell_bold), Paragraph("Watermarking (2 minutes) & Fenêtrage temporel glissant / basculant (1 à 5 min)", table_cell), Paragraph("Traitement des données désordonnées et en retard", table_cell)],
        [Paragraph("<b>Jointure Hybride</b>", table_cell_bold), Paragraph("Stream-Static Join entre le flux événementiel et la dimension catalogue produits", table_cell), Paragraph("Enrichissement temps réel sans explosion mémoire", table_cell)],
        [Paragraph("<b>Résilience & Sémantique</b>", table_cell_bold), Paragraph("Write-Ahead Checkpointing pour garantir la sémantique <i>At-least-once</i> / Idempotente", table_cell), Paragraph("Tolérance aux pannes sans perte de transactions", table_cell)],
    ]
    comp_table = Table(comp_data, colWidths=[4.0 * cm, 8.0 * cm, 5.0 * cm])
    comp_table.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), PRIMARY),
        ("GRID", (0, 0), (-1, -1), 0.5, BORDER_COL),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, LIGHT_BG]),
        ("TOPPADDING", (0, 0), (-1, -1), 4),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 4),
    ]))
    story.append(comp_table)
    story.append(Spacer(1, 10))

    # =========================================================================
    # SECTION 3: SPÉCIFICATIONS FONCTIONNELLES DÉTAILLÉES
    # =========================================================================
    story.append(Paragraph("3. Spécifications Fonctionnelles (SF-01 à SF-06)", h1_style))
    story.append(HRFlowable(width="100%", thickness=1, color=BORDER_COL, spaceBefore=0, spaceAfter=8))

    sf_data = [
        [Paragraph("Code", table_header), Paragraph("Intitulé", table_header), Paragraph("Règle Fonctionnelle & Description", table_header)],
        [Paragraph("<b>SF-01</b>", table_cell_bold), Paragraph("Génération & Ingestion continue", table_cell),
         Paragraph("Production de flux d'événements synthétiques d'activité utilisateur (<i>view, add_to_cart, purchase, search, remove_from_cart</i>) vers Kafka topic <code>stream_events</code> ou répertoire tampon de simulation.", table_cell)],
        [Paragraph("<b>SF-02</b>", table_cell_bold), Paragraph("Schéma strict & Rejet explicite", table_cell),
         Paragraph("Application d'un schéma explicite <code>EVENT_SCHEMA</code> (aucun <i>inferSchema</i>). Les payloads JSON corrompus ou champs obligatoires manquants sont tracés et exclus sans faire crasher le moteur.", table_cell)],
        [Paragraph("<b>SF-03</b>", table_cell_bold), Paragraph("Anonymisation des clients", table_cell),
         Paragraph("Conformité RGPD : hachage cryptographique irréversible SHA-256 du <code>customer_id</code> dès l'émission de l'événement.", table_cell)],
        [Paragraph("<b>SF-04</b>", table_cell_bold), Paragraph("Enrichissement Stream-Static", table_cell),
         Paragraph("Jointure en temps réel du flux d'événements avec le catalogue produits de la couche Silver (<code>product_name</code>, <code>category</code>).", table_cell)],
        [Paragraph("<b>SF-05</b>", table_cell_bold), Paragraph("Agrégations fenêtrées & Watermarking", table_cell),
         Paragraph("Calcul des métriques (comptage par type d'événement et par catégorie produit) par fenêtre de 1 min. Les événements avec un retard supérieur à 2 min sont purgés de l'état mémoire.", table_cell)],
        [Paragraph("<b>SF-06</b>", table_cell_bold), Paragraph("Double Sink (Data Lake & Serving)", table_cell),
         Paragraph("Écriture des micro-batchs validés en Parquet partitionné avec checkpoints, et alimentation de la base de serving pour interrogation SQL en temps réel.", table_cell)],
    ]
    sf_table = Table(sf_data, colWidths=[1.8 * cm, 4.2 * cm, 11.0 * cm])
    sf_table.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), PRIMARY),
        ("GRID", (0, 0), (-1, -1), 0.5, BORDER_COL),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, LIGHT_BG]),
        ("TOPPADDING", (0, 0), (-1, -1), 4),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 4),
    ]))
    story.append(sf_table)
    story.append(Spacer(1, 10))

    # =========================================================================
    # SECTION 4: SPÉCIFICATIONS TECHNIQUES & SCHÉMAS
    # =========================================================================
    story.append(Paragraph("4. Spécifications Techniques & Schémas de Données", h1_style))
    story.append(HRFlowable(width="100%", thickness=1, color=BORDER_COL, spaceBefore=0, spaceAfter=8))

    story.append(Paragraph("<b>4.1. Schéma JSON des Événements Bruts (Topic : <code>stream_events</code>)</b>", h2_style))
    schema_data = [
        [Paragraph("Champ", table_header), Paragraph("Type PySpark", table_header), Paragraph("Nullable", table_header), Paragraph("Règle de Gestion / Exemple", table_header)],
        [Paragraph("<code>event_id</code>", table_cell_bold), Paragraph("StringType", table_cell), Paragraph("Oui (filtré)", table_cell), Paragraph("Identifiant unique : <code>EVT-00000001</code>. Rejet si vide ou null.", table_cell)],
        [Paragraph("<code>event_time</code>", table_cell_bold), Paragraph("StringType", table_cell), Paragraph("Oui (filtré)", table_cell), Paragraph("Timestamp UTC ISO : <code>YYYY-MM-DD HH:MM:SS</code>.", table_cell)],
        [Paragraph("<code>event_type</code>", table_cell_bold), Paragraph("StringType", table_cell), Paragraph("Oui (filtré)", table_cell), Paragraph("Valeurs autorisées : <i>view, add_to_cart, purchase, search, remove_from_cart</i>.", table_cell)],
        [Paragraph("<code>product_id</code>", table_cell_bold), Paragraph("StringType", table_cell), Paragraph("Oui", table_cell), Paragraph("Identifiant produit : <code>PROD-0001</code>. Clé de jointure statique.", table_cell)],
        [Paragraph("<code>customer_id_anonymized</code>", table_cell_bold), Paragraph("StringType", table_cell), Paragraph("Oui", table_cell), Paragraph("Empreinte SHA-256 tronquée (16 caractères).", table_cell)],
    ]
    schema_table = Table(schema_data, colWidths=[3.8 * cm, 3.2 * cm, 2.5 * cm, 7.5 * cm])
    schema_table.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), SECONDARY),
        ("GRID", (0, 0), (-1, -1), 0.5, BORDER_COL),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, LIGHT_BG]),
        ("TOPPADDING", (0, 0), (-1, -1), 3),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
    ]))
    story.append(schema_table)
    story.append(Spacer(1, 8))

    story.append(Paragraph("<b>4.2. Schéma de Sortie Agrégée (Parquet Sink & Serving)</b>", h2_style))
    out_schema_data = [
        [Paragraph("Champ Résultat", table_header), Paragraph("Type PySpark", table_header), Paragraph("Description Analytique", table_header)],
        [Paragraph("<code>window_start</code>", table_cell_bold), Paragraph("TimestampType", table_cell), Paragraph("Début de la fenêtre temporelle de 1 minute.", table_cell)],
        [Paragraph("<code>window_end</code>", table_cell_bold), Paragraph("TimestampType", table_cell), Paragraph("Fin de la fenêtre temporelle de 1 minute.", table_cell)],
        [Paragraph("<code>event_type</code>", table_cell_bold), Paragraph("StringType", table_cell), Paragraph("Type d'action utilisateur.", table_cell)],
        [Paragraph("<code>category</code>", table_cell_bold), Paragraph("StringType", table_cell), Paragraph("Catégorie du produit enrichie via la jointure catalogue.", table_cell)],
        [Paragraph("<code>event_count</code>", table_cell_bold), Paragraph("LongType", table_cell), Paragraph("Volume total d'événements comptabilisés dans la fenêtre.", table_cell)],
    ]
    out_table = Table(out_schema_data, colWidths=[4.0 * cm, 3.5 * cm, 9.5 * cm])
    out_table.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), SECONDARY),
        ("GRID", (0, 0), (-1, -1), 0.5, BORDER_COL),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, LIGHT_BG]),
        ("TOPPADDING", (0, 0), (-1, -1), 3),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
    ]))
    story.append(out_table)
    story.append(Spacer(1, 10))

    # =========================================================================
    # SECTION 5: PLAN DE TESTS & CRITÈRES D'ACCEPTATION
    # =========================================================================
    story.append(Paragraph("5. Matrice de Tests & Critères d'Évaluation Académique", h1_style))
    story.append(HRFlowable(width="100%", thickness=1, color=BORDER_COL, spaceBefore=0, spaceAfter=8))

    test_data = [
        [Paragraph("ID Test", table_header), Paragraph("Scénario de Validation", table_header), Paragraph("Comportement Attendu", table_header), Paragraph("Statut", table_header)],
        [Paragraph("<b>TEST-STR-01</b>", table_cell_bold), Paragraph("Génération & Injection d'anomalies", table_cell),
         Paragraph("Le producteur injecte ~5% d'événements corrompus (JSON cassé, ID vide).", table_cell), Paragraph("<font color='#2F855A'><b>CONFORME</b></font>", table_cell)],
        [Paragraph("<b>TEST-STR-02</b>", table_cell_bold), Paragraph("Filtrage & Résilience du Consumer", table_cell),
         Paragraph("Le consumer PySpark écarte les événements non conformes sans lever d'exception bloquante.", table_cell), Paragraph("<font color='#2F855A'><b>CONFORME</b></font>", table_cell)],
        [Paragraph("<b>TEST-STR-03</b>", table_cell_bold), Paragraph("Enrichissement Catalogue Statique", table_cell),
         Paragraph("Les événements avec <code>product_id</code> valide reçoivent <code>product_name</code> et <code>category</code>.", table_cell), Paragraph("<font color='#2F855A'><b>CONFORME</b></font>", table_cell)],
        [Paragraph("<b>TEST-STR-04</b>", table_cell_bold), Paragraph("Watermarking & Fermeture de fenêtre", table_cell),
         Paragraph("Les fenêtres dont le temps est inférieur au watermark sont matérialisées sur disque.", table_cell), Paragraph("<font color='#2F855A'><b>CONFORME</b></font>", table_cell)],
        [Paragraph("<b>TEST-STR-05</b>", table_cell_bold), Paragraph("Vérification Idempotence Parquet", table_cell),
         Paragraph("Le dossier checkpoints permet la reprise transparente du flux sans doublon.", table_cell), Paragraph("<font color='#2F855A'><b>CONFORME</b></font>", table_cell)],
    ]
    test_table = Table(test_data, colWidths=[2.5 * cm, 5.0 * cm, 7.5 * cm, 2.0 * cm])
    test_table.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), PRIMARY),
        ("GRID", (0, 0), (-1, -1), 0.5, BORDER_COL),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, LIGHT_BG]),
        ("TOPPADDING", (0, 0), (-1, -1), 4),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 4),
    ]))
    story.append(test_table)
    story.append(Spacer(1, 12))

    # =========================================================================
    # SECTION 6: GUIDE D'EXÉCUTION RAPIDE
    # =========================================================================
    story.append(Paragraph("6. Commandes d'Exécution & Démonstration", h1_style))
    story.append(HRFlowable(width="100%", thickness=1, color=BORDER_COL, spaceBefore=0, spaceAfter=8))
    cmds_html = (
        "<b>1. Produire le flux d'événements (mode local simulé ou Kafka) :</b><br/>"
        "<code>.\\.venv\\Scripts\\python.exe src/streaming/producer.py --simulate --total-events 60 --events-per-second 50</code><br/><br/>"
        "<b>2. Lancer le traitement Spark Structured Streaming enrichi :</b><br/>"
        "<code>.\\.venv\\Scripts\\python.exe src/streaming/consumer.py --simulate-dir data/streaming/events_raw --trigger-once</code><br/><br/>"
        "<b>3. Vérifier les agrégations analytiques fenêtrées générées :</b><br/>"
        "<code>.\\.venv\\Scripts\\python.exe src/streaming/consumer.py --verify-only</code><br/><br/>"
        "<b>4. Lancer la suite de tests unitaires dédiée au streaming :</b><br/>"
        "<code>.\\.venv\\Scripts\\pytest tests/test_streaming.py -v</code>"
    )
    cmd_table = Table([[Paragraph(cmds_html, body_style)]], colWidths=[17.0 * cm])
    cmd_table.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, -1), LIGHT_BG),
        ("BOX", (0, 0), (-1, -1), 0.5, BORDER_COL),
        ("LEFTPADDING", (0, 0), (-1, -1), 10),
        ("RIGHTPADDING", (0, 0), (-1, -1), 10),
        ("TOPPADDING", (0, 0), (-1, -1), 8),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 8),
    ]))
    story.append(cmd_table)

    # Build the PDF with NumberedCanvas
    doc.build(story, canvasmaker=NumberedCanvas)
    print(f"[OK] Cahier des charges PDF successfully generated at: {output_pdf_path}")


if __name__ == "__main__":
    target_pdf = PROJECT_ROOT / "docs" / "Cahier_des_Charges_Streaming_BigData.pdf"
    build_cahier_des_charges_pdf(target_pdf)
