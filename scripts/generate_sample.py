import pandas as pd

# Ruta al archivo original descargado de Kaggle
ruta_original = "data/raw/PS_20174392719_1491204439457_log.csv"

print("Cargando dataset completo...")
df = pd.read_csv(ruta_original)

# Separar fraude y no-fraude
fraude = df[df["isFraud"] == 1]
no_fraude = df[df["isFraud"] == 0]

print(f"Total filas: {len(df)}")
print(f"Casos de fraude: {len(fraude)}")

# Tomamos TODOS los fraudes y completamos con no-fraude aleatorio hasta 200k
n_no_fraude = 200000 - len(fraude)
no_fraude_sample = no_fraude.sample(n=n_no_fraude, random_state=42)

# Combinar y mezclar el orden
muestra = pd.concat([fraude, no_fraude_sample]).sample(frac=1, random_state=42).reset_index(drop=True)

# Guardar en la misma carpeta raw, con nombre distinto
ruta_salida = "data/raw/paysim_sample_200k.csv"
muestra.to_csv(ruta_salida, index=False)

print(f"Muestra final: {len(muestra)} filas")
print(f"Fraude en la muestra: {muestra['isFraud'].sum()} ({muestra['isFraud'].mean()*100:.3f}%)")
print(f"Guardado en: {ruta_salida}")