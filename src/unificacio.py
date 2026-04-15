import duckdb
import pandas as pd

def check_ia_dataset():
    con = duckdb.connect("exploitation_zone/bda_project1_gold.db")
    
    # Fem un INNER JOIN de les 3 taules fent servir el wikidata_id
    # Nota: Agreguem dades (mitjanes o sumes) per tenir una fila per barri, 
    # que és el que sol necessitar un model d'IA.
    
    query = """
    SELECT 
        i.nom_barri,
        i.wikidata_id,
        AVG(i.preu) AS preu_mitja_lloguer,
        COUNT(DISTINCT a.id_expedient) AS total_accidents,
        COUNT(DISTINCT c.nom) AS total_locals_comercials
    FROM gold_idealista i
    INNER JOIN gold_accidents a ON i.wikidata_id = a.wikidata_id
    INNER JOIN gold_cens_locals c ON i.wikidata_id = c.wikidata_id
    GROUP BY i.nom_barri, i.wikidata_id
    ORDER BY total_accidents DESC
    LIMIT 10
    """
    
    print("🤖 --- PREPARANT DATASET PER A MODEL D'IA (INNER JOIN) --- 🤖")
    print("Fent match per wikidata_id a les 3 taules...\n")
    
    try:
        df_ia = con.execute(query).fetchdf()
        
        if not df_ia.empty:
            print("✅ JOIN EXITÓS. Mostrant els primers 10 barris unificats:")
            print(df_ia.to_string(index=False))
            
            # Verificació de salut del dataset
            files_totals = con.execute("SELECT COUNT(DISTINCT wikidata_id) FROM gold_idealista").fetchone()[0]
            files_join = len(df_ia)
            print(f"\n📊 Cobertura del Join: {files_join} barris tenen dades completes a les 3 fonts.")
        else:
            print("⚠️ El Inner Join ha retornat 0 files. Revisa si els wikidata_id coincideixen.")
            
    except Exception as e:
        print(f"❌ Error en el Join: {e}")
        
    con.close()

if __name__ == "__main__":
    check_ia_dataset()