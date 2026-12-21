# MÓDULO: GAS | SUBMÓDULO: CRON_AUDITOR_GLP | CONDICIÓN: OBLIGATORIO | TIPO: 1
# -*- coding: utf-8 -*-
import os
import sys
import time
import html
import json
from datetime import datetime
import MySQLdb
import MySQLdb.cursors
import requests
from dotenv import load_dotenv

# Garantizar resolución del paquete local `app` al ejecutarse desde cron o terminal
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from app import obtener_config_bd_entorno


def _obtener_token_telegram_glp():
    return (
        os.environ.get("TELEGRAM_TOKEN_GLP")
        or os.environ.get("TOKEN_TELEGRAM")
        or ""
    ).strip()


def _esc_html(valor):
    """Escapa caracteres especiales para envío seguro con parse_mode='HTML' en Telegram."""
    return html.escape(str(valor if valor is not None else ""), quote=False)


def _parsear_lista_json_segura(valor):
    """Convierte una cadena JSON o lista en un conjunto en minúsculas sin lanzar excepciones."""
    if not valor:
        return set()
    if isinstance(valor, (list, tuple, set)):
        return {str(x).strip().lower() for x in valor if str(x).strip()}
    texto = str(valor).strip()
    if not texto:
        return set()
    try:
        parsed = json.loads(texto)
        if isinstance(parsed, list):
            return {str(x).strip().lower() for x in parsed if str(x).strip()}
    except Exception:
        return {s.strip().lower() for s in texto.split(",") if s.strip()}
    return set()


def _usuario_autorizado_alerta_glp(row_usr):
    """
    Valida si el usuario pertenece a los perfiles operativos/controladores del paquete
    URE-GLP (`controlador_glp`, `operador_glp` y sus alias históricos `supervisor_gas`,
    `controlador_gas`, `operador_gas`) o es un `administrador_operaciones` con el
    controlador granular `controlador_glp` habilitado.
    """
    perfil_low = str(row_usr.get("perfil") or "").strip().lower()
    perfiles_directos_glp = {
        "controlador_glp",
        "supervisor_gas",
        "controlador_gas",
        "operador_glp",
        "operador_gas"
    }
    if perfil_low in perfiles_directos_glp:
        return True

    if perfil_low == "administrador_operaciones":
        mods_usr = _parsear_lista_json_segura(row_usr.get("modulos_habilitados_usuario"))
        if mods_usr.intersection({"controlador_glp", "supervisor_gas", "controlador_gas"}):
            return True

    return False


def enviar_telegram(chat_id, mensaje, token_telegram, max_reintentos=3):
    if not token_telegram:
        print("❌ Error: TELEGRAM_TOKEN_GLP no configurado en variables de entorno.")
        return False

    url = f"https://api.telegram.org/bot{token_telegram}/sendMessage"
    data = {"chat_id": chat_id, "text": mensaje, "parse_mode": "HTML"}

    # Sistema de Reintentos Automáticos (Retry-Backoff) para fallos de red o Proxy 503
    for intento in range(1, max_reintentos + 1):
        try:
            resp = requests.post(url, data=data, timeout=15)
            if resp.status_code == 200:
                return True

            cuerpo_err = (resp.text or "").lower()
            if resp.status_code in (400, 403) and (
                "chat not found" in cuerpo_err
                or "bot was blocked" in cuerpo_err
                or "user is deactivated" in cuerpo_err
            ):
                print(f"⚠️ Telegram: chat_id {chat_id} inactivo o bloqueado para el bot GLP: {resp.text}")
                return False

            print(f"⚠️ [Intento {intento}] Telegram rechazó el mensaje a {chat_id}: {resp.text}")
        except Exception as e:
            print(f"❌ [Intento {intento}] Error de red enviando a {chat_id}: {e}")

        if intento < max_reintentos:
            time.sleep(5)

    print(f"💀 Fracaso definitivo enviando a {chat_id} tras {max_reintentos} intentos por inestabilidad de red.")
    return False


def auditar_granjas():
    load_dotenv()
    cfg_bd = obtener_config_bd_entorno(cargar_env=False)
    token_telegram = _obtener_token_telegram_glp()
    chat_copia_seguridad = os.environ.get("TELEGRAM_CHAT_COPIA_GLP", "5368207368").strip()

    print(
        f"🚀 INICIANDO AUDITORÍA - TANQUEOS NO REGISTRADOS: {datetime.now()} "
        f"| ENTORNO: {cfg_bd['entorno'].upper()} | BD: {cfg_bd['db']}"
    )

    if not token_telegram:
        print("❌ Error: No se encontró TELEGRAM_TOKEN_GLP en .env / os.environ. Abortando auditoría.")
        return

    conn = None
    cur = None
    try:
        conn = MySQLdb.connect(
            host=cfg_bd["host"],
            user=cfg_bd["user"],
            passwd=cfg_bd["password"],
            db=cfg_bd["db"],
            port=cfg_bd["port"],
            charset="utf8mb4"
        )

        # REFRESCO FORZADO: Evita lecturas obsoletas de transacciones previas cacheadas (Ley 5)
        conn.commit()

        cur = conn.cursor(MySQLdb.cursors.DictCursor)

        # Verificar compatibilidad de columna granular `modulos_habilitados_usuario` en `usuarios`
        cur.execute("SHOW COLUMNS FROM usuarios LIKE 'modulos_habilitados_usuario'")
        tiene_col_modulos_usr = bool(cur.fetchone())

        alertas_por_empresa = {}

        # Cargar empresas con lotes activos normalizando la llave `id_empresa` como string canónico
        cur.execute("SELECT DISTINCT id_empresa, empresa FROM cardex_glp WHERE estatus_lote = 'ACTIVO'")
        empresas_activas = cur.fetchall()
        for emp in empresas_activas:
            emp_id = str(emp["id_empresa"] or "").strip()
            if not emp_id:
                continue
            alertas_por_empresa[emp_id] = {
                "nombre": emp["empresa"],
                "alertas_pedidos": [],
                "alertas_aprobaciones": []
            }

        # -----------------------------------------------------------------
        # SITUACIÓN 1: INICIO CALEFACCIÓN CON ARRIBO CONFIRMADO SIN TANQUEO
        # -----------------------------------------------------------------
        query_tanqueos_no_registrados = """
            SELECT
                c.fecha,
                c.ubicacion,
                c.estatus_lote,
                c.codigo_pedido,
                c.operacion,
                c.id_empresa,
                c.empresa
            FROM cardex_glp c
            INNER JOIN (
                SELECT
                    id_empresa,
                    ubicacion,
                    MAX(id) AS ultimo_id
                FROM cardex_glp
                WHERE estatus_lote = 'ACTIVO'
                  AND operacion = 'inicio_calefaccion'
                  AND fecha_llegada_pollitos IS NOT NULL
                  AND codigo_pedido IS NOT NULL
                  AND TRIM(codigo_pedido) <> ''
                GROUP BY id_empresa, ubicacion
            ) ult
                ON c.id = ult.ultimo_id
               AND c.id_empresa = ult.id_empresa
            WHERE NOT EXISTS (
                SELECT 1
                FROM cardex_glp t
                WHERE t.id_empresa = c.id_empresa
                  AND TRIM(t.ubicacion) COLLATE utf8mb4_general_ci = TRIM(c.ubicacion) COLLATE utf8mb4_general_ci
                  AND (
                      (t.codigo_pedido IS NOT NULL AND TRIM(t.codigo_pedido) <> '' AND t.codigo_pedido COLLATE utf8mb4_general_ci = c.codigo_pedido COLLATE utf8mb4_general_ci)
                      OR (t.lote COLLATE utf8mb4_general_ci = c.lote COLLATE utf8mb4_general_ci AND t.id > c.id)
                  )
                  AND t.operacion = 'tanqueo'
            )
            ORDER BY c.ubicacion;
        """
        cur.execute(query_tanqueos_no_registrados)
        registros_situacion1 = cur.fetchall()

        for reg in registros_situacion1:
            emp_id = str(reg["id_empresa"] or "").strip()
            if not emp_id:
                continue
            if emp_id not in alertas_por_empresa:
                alertas_por_empresa[emp_id] = {
                    "nombre": reg["empresa"],
                    "alertas_pedidos": [],
                    "alertas_aprobaciones": []
                }

            cod_pedido = reg["codigo_pedido"] if reg["codigo_pedido"] else "S/N"
            fec_val = reg.get("fecha")
            fec_str = fec_val.strftime("%Y-%m-%d") if hasattr(fec_val, "strftime") else (str(fec_val) if fec_val else "N/A")

            alertas_por_empresa[emp_id]["alertas_pedidos"].append(
                f"📍 <b>Ubicación: {_esc_html(reg['ubicacion'])}</b>\n"
                f"   • Código Pedido: {_esc_html(cod_pedido)}\n"
                f"   • Última Operación: {_esc_html(reg['operacion'])}\n"
                f"   • Fecha: {_esc_html(fec_str)}\n"
                f"   • Estado: Arribo confirmado, esperando tanqueo"
            )

        # -----------------------------------------------------------------
        # SITUACIÓN 2: PEDIDOS POR CONSUMO PENDIENTES DE TANQUEO
        # -----------------------------------------------------------------
        query_aprobaciones = """
            SELECT
                p.cliente AS empresa,
                p.ubicacion,
                p.codigo_pedido,
                p.estatus_flujo,
                e.nit AS id_empresa,
                COALESCE(p.fecha_solicitud, p.fecha_registro) AS fecha_referencia
            FROM pedidos_gas_glp p
            JOIN empresas e
                ON REPLACE(REPLACE(TRIM(UPPER(p.cliente)), '.', ''), ' ', '') COLLATE utf8mb4_general_ci =
                   REPLACE(REPLACE(TRIM(UPPER(e.nombre_comercial)), '.', ''), ' ', '') COLLATE utf8mb4_general_ci
            WHERE p.estatus_lote = 'ACTIVO'
              AND p.estatus_flujo IN ('aprobado_webmaster', 'pendiente_aprobacion')
              AND NOT EXISTS (
                  SELECT 1
                  FROM cardex_glp c
                  WHERE c.id_empresa = e.nit
                    AND TRIM(c.ubicacion) COLLATE utf8mb4_general_ci = TRIM(p.ubicacion) COLLATE utf8mb4_general_ci
                    AND (
                        (c.codigo_pedido IS NOT NULL AND TRIM(c.codigo_pedido) <> '' AND c.codigo_pedido COLLATE utf8mb4_general_ci = p.codigo_pedido COLLATE utf8mb4_general_ci)
                        OR (c.lote COLLATE utf8mb4_general_ci = p.lote COLLATE utf8mb4_general_ci AND c.fecha >= COALESCE(p.fecha_solicitud, p.fecha_registro))
                    )
                    AND c.operacion = 'tanqueo'
              )
            ORDER BY p.ubicacion;
        """
        cur.execute(query_aprobaciones)
        registros_situacion2 = cur.fetchall()

        for reg in registros_situacion2:
            emp_id = str(reg["id_empresa"] or "").strip()
            if not emp_id:
                continue
            if emp_id not in alertas_por_empresa:
                alertas_por_empresa[emp_id] = {
                    "nombre": reg["empresa"],
                    "alertas_pedidos": [],
                    "alertas_aprobaciones": []
                }

            estado_ui = (
                "Aprobado (Esperando tanqueo físico)"
                if reg["estatus_flujo"] == "aprobado_webmaster"
                else "En Trámite (Posible tanqueo adelantado)"
            )
            fec_ref = reg.get("fecha_referencia")
            fec_str = fec_ref.strftime("%Y-%m-%d") if hasattr(fec_ref, "strftime") else (str(fec_ref)[:10] if fec_ref else "Desconocida")

            alertas_por_empresa[emp_id]["alertas_aprobaciones"].append(
                f"📋 <b>Ubicación: {_esc_html(reg['ubicacion'])}</b>\n"
                f"   • Código Pedido: {_esc_html(reg['codigo_pedido'])}\n"
                f"   • Fecha Solicitud: {_esc_html(fec_str)}\n"
                f"   • Estado: {_esc_html(estado_ui)}"
            )

        # -----------------------------------------------------------------
        # ENSAMBLAJE Y ENVÍO DE INFORMES A TELEGRAM (AISLAMIENTO LEY 1)
        # -----------------------------------------------------------------
        for emp_id, datos in alertas_por_empresa.items():
            # FILTRO ANTI-FANTASMA: Si no hay novedades en ninguno de los dos bloques, NO enviar reporte.
            if not datos.get("alertas_pedidos") and not datos.get("alertas_aprobaciones"):
                continue

            if tiene_col_modulos_usr:
                cur.execute("""
                    SELECT TRIM(telegram_id) AS telegram_id,
                           perfil,
                           modulos_habilitados_usuario
                    FROM usuarios
                    WHERE empresa_id = %s
                      AND LOWER(TRIM(perfil)) IN (
                          'controlador_glp',
                          'supervisor_gas',
                          'controlador_gas',
                          'operador_glp',
                          'operador_gas',
                          'administrador_operaciones'
                      )
                      AND telegram_id IS NOT NULL
                      AND TRIM(telegram_id) != ''
                """, (emp_id,))
            else:
                cur.execute("""
                    SELECT TRIM(telegram_id) AS telegram_id,
                           perfil
                    FROM usuarios
                    WHERE empresa_id = %s
                      AND LOWER(TRIM(perfil)) IN (
                          'controlador_glp',
                          'supervisor_gas',
                          'controlador_gas',
                          'operador_glp',
                          'operador_gas'
                      )
                      AND telegram_id IS NOT NULL
                      AND TRIM(telegram_id) != ''
                """, (emp_id,))
            usuarios_destino = cur.fetchall()

            destinatarios_unicos = set()
            for u in usuarios_destino:
                if _usuario_autorizado_alerta_glp(u):
                    tg_id = str(u.get("telegram_id") or "").strip()
                    if tg_id:
                        destinatarios_unicos.add(tg_id)

            # Copia de seguridad central
            if chat_copia_seguridad:
                destinatarios_unicos.add(chat_copia_seguridad)

            # Encabezado
            mensaje = f"📊 <b>REPORTE DIARIO GLP</b> 📊\nEmpresa: {_esc_html(datos['nombre'])}\n\n"

            # Bloque 1: Situación Uno
            mensaje += "🚨 <b>TANQUEOS PENDIENTES (INICIO LOTE):</b>\n"
            if not datos.get("alertas_pedidos"):
                mensaje += "✅ <i>Todo en orden. No hay operaciones omitidas.</i>\n\n"
            else:
                mensaje += "\n\n".join(datos["alertas_pedidos"]) + "\n\n"

            # Bloque 2: Situación Dos
            mensaje += "⚠️ <b>TANQUEOS PENDIENTES (PEDIDOS DE CONSUMO):</b>\n"
            if not datos.get("alertas_aprobaciones"):
                mensaje += "✅ <i>Todo en orden. No hay pedidos de consumo sin tanquear.</i>"
            else:
                mensaje += "\n\n".join(datos["alertas_aprobaciones"])

            # Enviar a la red de usuarios autorizados del inquilino
            for chat_id in destinatarios_unicos:
                enviar_telegram(chat_id, mensaje, token_telegram)

        print("✅ Auditoría de tanqueos no registrados finalizada correctamente.")

    except Exception as e:
        print(f"❌ Error crítico en el auditor: {e}")
    finally:
        if cur:
            try:
                cur.close()
            except Exception:
                pass
        if conn:
            try:
                conn.close()
            except Exception:
                pass


if __name__ == "__main__":
    auditar_granjas()