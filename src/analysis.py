import duckdb
import pandas as pd

from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler
from sklearn.impute import SimpleImputer
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import accuracy_score, classification_report

# 1. LOAD DATA
con = duckdb.connect("exploitation_zone/bda_project1_exploitation.db")
df = con.execute("SELECT * FROM explotacio_barri").fetchdf()
con.close()

print("Dataset carregat:")
print(df.head())

# 2. FEATURE ENGINEERING 🔥

# evitar divisió per 0
df["num_locals"] = df["num_locals"].replace(0, 1)

# nova feature
df["accidents_per_local"] = df["num_accidents"] / df["num_locals"]

# label (classificació)
df["car"] = (df["preu_mig"] > df["preu_mig"].median()).astype(int)

# 3. FEATURES / TARGET
X = df[[
    "superficie_mitjana",
    "num_accidents",
    "num_locals",
    "accidents_per_local"
]]

y = df["car"]

# 4. SPLIT
X_train, X_test, y_train, y_test = train_test_split(
    X, y, test_size=0.2, random_state=42
)

# 5. PREPROCESSING PIPELINE

num_features = X.columns

num_pipeline = Pipeline([
    ("imputer", SimpleImputer(strategy="median")),
    ("scaler", StandardScaler())
])

preprocessor = ColumnTransformer([
    ("num", num_pipeline, num_features)
])

# 6. MODEL PIPELINE

pipeline = Pipeline([
    ("preprocessing", preprocessor),
    ("model", RandomForestClassifier(random_state=42))
])

# 7. TRAIN
pipeline.fit(X_train, y_train)

# 8. PREDICT
y_pred = pipeline.predict(X_test)

# 9. EVALUATE
acc = accuracy_score(y_test, y_pred)

print(f"\n🎯 Accuracy: {acc:.3f}")
print("\n📊 Classification Report:")
print(classification_report(y_test, y_pred))