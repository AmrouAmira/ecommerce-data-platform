import pandas as pd
from pathlib import Path

file_path = Path("data/raw/online_retail_II.xlsx")

# Vérifier que le fichier existe
if not file_path.exists():
    raise FileNotFoundError(f"Fichier introuvable : {file_path}")

# Lire les données Excel
df = pd.read_excel(file_path, sheet_name=0)

# Afficher les premières lignes
print(df.head())

# Afficher les dimensions
print("Nombre de lignes et colonnes :", df.shape)

# Afficher les types de données
print(df.dtypes)

# Vérifier les valeurs manquantes
print(df.isnull().sum())