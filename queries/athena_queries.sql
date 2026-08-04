-- ============================================
-- Query 1: Volumen y monto por tipo de transacción
-- ============================================
SELECT 
    type,
    COUNT(*) AS cantidad_transacciones,
    CAST(ROUND(SUM(amount), 2) AS DECIMAL(18,2)) AS monto_total,
    ROUND(AVG(amount), 2) AS monto_promedio
FROM curated_paysim
GROUP BY type
ORDER BY monto_total DESC;


-- ============================================
-- Query 2: Transacciones marcadas con risk_flag por tipo
-- ============================================
SELECT 
    type,
    COUNT(*) AS total_transacciones,
    SUM(risk_flag) AS transacciones_riesgo,
    ROUND(SUM(risk_flag) * 100.0 / COUNT(*), 3) AS pct_riesgo
FROM curated_paysim
GROUP BY type
ORDER BY transacciones_riesgo DESC;


-- ============================================
-- Query 3: Validación del risk_flag contra fraude real (matriz de confusión simplificada)
-- Resultado: 100% precisión, ~65% recall sobre TRANSFER/CASH_OUT
-- ============================================
SELECT 
    risk_flag,
    isfraud,
    COUNT(*) AS cantidad
FROM curated_paysim
WHERE type IN ('TRANSFER', 'CASH_OUT')
GROUP BY risk_flag, isfraud
ORDER BY risk_flag DESC, isfraud DESC;


-- ============================================
-- Query 4: Top 10 cuentas destino por monto recibido (posibles cuentas mula)
-- ============================================
SELECT 
    namedest,
    COUNT(*) AS transacciones_recibidas,
    CAST(ROUND(SUM(amount), 2) AS DECIMAL(18,2)) AS monto_total_recibido
FROM curated_paysim
GROUP BY namedest
ORDER BY monto_total_recibido DESC
LIMIT 10;


-- ============================================
-- Query 5: Distribución de inconsistencias de saldo por tipo
-- HALLAZGOS: 
-- CASH_IN da 100% "false" porque la fórmula de consistencia
-- (oldbalance - amount = newbalance) solo aplica a tipos donde el dinero SALE de la cuenta origen. 
--- Para CASH_IN debería ser oldbalance + amount.
-- Además, la comparación exacta (==) entre floats puede generar falsos "inconsistentes" por errores de precisión decimal.
-- Pendiente: corregir en el Glue Job con lógica del script.
-- ============================================
SELECT 
    type,
    saldo_origen_consistente,
    COUNT(*) AS cantidad
FROM curated_paysim
GROUP BY type, saldo_origen_consistente
ORDER BY type, saldo_origen_consistente;