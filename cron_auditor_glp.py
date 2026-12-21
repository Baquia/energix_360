# MÓDULO: GAS | SUBMÓDULO: CRON_AUDITOR_GLP | CONDICIÓN: OBLIGATORIO | TIPO: 1
# -*- coding: utf-8 -*-
import os
import re
import sys
import time
import html
import json
from datetime import datetime
import MySQLdb
import MySQLdb.cursors
import requests
from dotenv import load_dotenv

# Garantizar resolución del paquete local `app` y del `.env` al ejecutarse desde cron o terminal
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

RUTA_ENV_PROYECTO = os.path.join(BASE_DIR, ".env")
if os.path.isfile(RUTA_ENV_PROYECTO):
    load_dotenv(RUTA_ENV_PROYECTO, override=False)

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


def _limpiar_tags_html(texto):
    """Elimina etiquetas HTML básicas para respaldo en texto plano si Telegram rechaza entidades."""
    return re.sub(r"</?(b|strong|i|em|code|pre)>", "", str(texto or ""))


def _dividir_mensaje_telegram(mensaje, max_len=3900):
    """
    Fragmenta mensajes extensos respetando saltos de bloque para no superar
    el límite de 4096 caracteres de la API de Telegram ni cortar etiquetas HTML.
    """
    texto = str(mensaje or "").strip()
    if not texto:
        return []
    if len(texto) <= max_len:
        return [texto]

    partes = []
    actual = ""
    for bloque in texto.split("\n\n"):
        candidato = f"{actual}\n\n{bloque}" if actual else bloque
        if len(candidato) <= max_len:
            actual = candidato
        else:
            if actual:
                partes.append(actual)
                actual = ""
            if len(bloque) <= max_len:
                actual = bloque
            else:
                for linea in bloque.split("\n"):
                    cand_linea = f"{actual}\n{linea}" if actual else linea
                    if len(cand_linea) <= max_len:
                        actual = cand_linea
                    else:
                        if actual:
                            partes.append(actual)
                        actual = linea[:max_len]
    if actual:
        partes.append(actual)
    return partes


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
    fragmentos = _dividir_mensaje_telegram(mensaje)
    if not fragmentos:
        return False

    for fragmento in fragmentos:
        data = {"chat_id": chat_id, "text": fragmento, "parse_mode": "HTML"}
        entregado = False

        # Sistema de Reintentos Automáticos (Retry-Backoff) para fallos de red o Proxy 503
        for intento in range(1, max_reintentos + 1):
            try:
                resp = requests.post(url, data=data, timeout=15)
                if resp.status_code == 200:
                    entregado = True
                    break

                cuerpo_err = (resp.text or "").lower()
                if resp.status_code in (400, 403) and (
                    "chat not found" in cuerpo_err
                    or "bot was blocked" in cuerpo_err
                    or "user is deactivated" in cuerpo_err
                ):
                    print(f"⚠️ Telegram: chat_id {chat_id} inactivo o bloqueado para el bot GLP: {resp.text}")
                    return False

                if resp.status_code == 400 and "parse" in cuerpo_err:
                    resp_plano = requests.post(
                        url,
                        data={"chat_id": chat_id, "text": _limpiar_tags_html(fragmento)},
                        timeout=15
                    )
                    if resp_plano.status_code == 200:
                        entregado = True
                        break

                print(f"⚠️ [Intento {intento}] Telegram rechazó el mensaje a {chat_id}: {resp.text}")
            except Exception as e:
                print(f"❌ [Intento {intento}] Error de red enviando a {chat_id}: {e}")

            if intento < max_reintentos:
                time.sleep(5)

        if not entregado:
            print(f"💀 Fracaso definitivo enviando a {chat_id} tras {max_reintentos} intentos por inestabilidad de red.")
            return False

    return True


def auditar_granjas():
    if os.path.isfile(RUTA_ENV_PROYECTO):
        load_dotenv(RUTA_ENV_PROYECTO, override=False)
    else:
        load_dotenv()

    cfg_bd = obtener_config_bd_entorno(cargar_env=False)
    token_telegram = _obtener_token_telegram_glp()
    chat_copia_seguridad = os.environ.get("TELEGRAM_CHAT_COPIA_GLP", "5368207368").strip()
    silenciar_sin_alertas = os.environ.get(
        "GLP_SILENCIAR_REPORTE_DIARIO_SIN_ALERTAS", "0"
    ).strip().lower() in ("1", "true", "si", "sí", "yes")

    print(
        f"🚀 INICIANDO AUDITORÍA - TANQUEOS NO REGISTRADOS: {datetime.now()} "
        f"| ENTORNO: {cfg_bd['entorno'].upper()} | BD: {cfg_bd['db']}"
    )

    if not token_telegram:
        print(
            f"❌ Error: No se encontró TELEGRAM_TOKEN_GLP en {RUTA_ENV_PROYECTO} ni en os.environ. "
            f"Abortando auditoría."
        )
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

        # Verificar compatibilidad de columnas opcionales en `usuarios` y `pedidos_gas_glp`
        cur.execute("SHOW COLUMNS FROM usuarios LIKE 'modulos_habilitados_usuario'")
        tiene_col_modulos_usr = bool(cur.fetchone())

        cur.execute("SHOW COLUMNS FROM pedidos_gas_glp LIKE 'estatus_lote'")
        tiene_col_estatus_lote_ped = bool(cur.fetchone())

        alertas_por_empresa = {}

        # Cargar empresas con lotes activos normalizando la llave `id_empresa` como string canónico
        cur.execute("""
            SELECT DISTINCT id_empresa, empresa
            FROM cardex_glp
            WHERE estatus_lote = 'ACTIVO'
              AND id_empresa IS NOT NULL
        """)
        empresas_activas = cur.fetchall()
        for emp in empresas_activas:
            emp_id = str(emp["id_empresa"] or "").strip()
            if not emp_id or emp_id == "0":
                continue
            if emp_id not in alertas_por_empresa:
                alertas_por_empresa[emp_id] = {
                    "nombre": emp["empresa"],
                    "alertas_pedidos": [],
                    "alertas_aprobaciones": []
                }

        if not alertas_por_empresa:
            print("ℹ️ No se detectaron empresas con lotes GLP en estado ACTIVO para auditar hoy.")
            return

        condicion_estatus_lote_ped = (
            "AND COALESCE(p.estatus_lote, 'ACTIVO') = 'ACTIVO'"
            if tiene_col_estatus_lote_ped
            else ""
        )

        # -----------------------------------------------------------------
        # AUDITORÍA AISLADA POR INQUILINO (CUMPLIMIENTO ESTRICTO LEY 1)
        # -----------------------------------------------------------------
        for emp_id, datos in alertas_por_empresa.items():
            # SITUACIÓN 1: INICIO CALEFACCIÓN CON ARRIBO REAL CONFIRMADO SIN TANQUEO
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
                    WHERE id_empresa = %s
                      AND estatus_lote = 'ACTIVO'
                      AND operacion = 'inicio_calefaccion'
                      AND (
                          LOCATE('| Conf. por ', COALESCE(registro, '')) > 0
                          OR (fecha < '2026-06-15' AND fecha_llegada_pollitos IS NOT NULL)
                          OR EXISTS (
                              SELECT 1
                              FROM cardex_glp op_c
                              WHERE op_c.id_empresa = cardex_glp.id_empresa
                                AND op_c.lote COLLATE utf8mb4_general_ci = cardex_glp.lote COLLATE utf8mb4_general_ci
                                AND op_c.operacion = 'consumo'
                          )
                      )
                      AND codigo_pedido IS NOT NULL
                      AND TRIM(codigo_pedido) <> ''
                    GROUP BY id_empresa, ubicacion
                ) ult
                    ON c.id = ult.ultimo_id
                   AND c.id_empresa = ult.id_empresa
                WHERE c.id_empresa = %s
                  AND NOT EXISTS (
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
                  AND NOT EXISTS (
                      SELECT 1
                      FROM pedidos_gas_glp p_chk
                      WHERE p_chk.codigo_pedido COLLATE utf8mb4_general_ci = c.codigo_pedido COLLATE utf8mb4_general_ci
                        AND (
                            LOWER(TRIM(COALESCE(p_chk.estatus, ''))) IN ('anulado', 'cancelado')
                            OR LOWER(TRIM(COALESCE(p_chk.estatus_flujo, ''))) IN (
                                'anulado_sin_evidencia',
                                'tanqueo_registrado',
                                'legalizado_extemporaneo',
                                'rechazado',
                                'cancelado'
                            )
                        )
                  )
                ORDER BY c.ubicacion;
            """
            cur.execute(query_tanqueos_no_registrados, (emp_id, emp_id))
            registros_situacion1 = cur.fetchall()

            for reg in registros_situacion1:
                cod_pedido = reg["codigo_pedido"] if reg["codigo_pedido"] else "S/N"
                fec_val = reg.get("fecha")
                fec_str = (
                    fec_val.strftime("%Y-%m-%d")
                    if hasattr(fec_val, "strftime")
                    else (str(fec_val) if fec_val else "N/A")
                )

                datos["alertas_pedidos"].append(
                    f"📍 <b>Ubicación: {_esc_html(reg['ubicacion'])}</b>\n"
                    f"   • Código Pedido: {_esc_html(cod_pedido)}\n"
                    f"   • Última Operación: {_esc_html(reg['operacion'])}\n"
                    f"   • Fecha: {_esc_html(fec_str)}\n"
                    f"   • Estado: Arribo confirmado, esperando tanqueo"
                )

            # SITUACIÓN 2: PEDIDOS POR CONSUMO / MANUALES PENDIENTES DE TANQUEO
            query_aprobaciones = f"""
                SELECT
                    p.cliente AS empresa,
                    p.ubicacion,
                    p.codigo_pedido,
                    p.estatus_flujo,
                    e.nit AS id_empresa,
                    COALESCE(p.fecha_solicitud, p.fecha_registro) AS fecha_referencia
                FROM pedidos_gas_glp p
                INNER JOIN empresas e
                    ON e.nit = %s
                   AND (
                       REPLACE(REPLACE(TRIM(UPPER(p.cliente)), '.', ''), ' ', '') COLLATE utf8mb4_general_ci =
                       REPLACE(REPLACE(TRIM(UPPER(e.nombre_comercial)), '.', ''), ' ', '') COLLATE utf8mb4_general_ci
                       OR REPLACE(REPLACE(TRIM(UPPER(p.cliente)), '.', ''), ' ', '') COLLATE utf8mb4_general_ci =
                       REPLACE(REPLACE(TRIM(UPPER(%s)), '.', ''), ' ', '') COLLATE utf8mb4_general_ci
                   )
                WHERE LOWER(TRIM(COALESCE(p.estatus, ''))) NOT IN ('cancelado', 'anulado')
                  {condicion_estatus_lote_ped}
                  AND p.estatus_flujo IN (
                      'aprobado_webmaster',
                      'pendiente_aprobacion',
                      'enviado_auto',
                      'pendiente_envio_auto'
                  )
                  AND EXISTS (
                      SELECT 1
                      FROM cardex_glp ca
                      WHERE ca.id_empresa = %s
                        AND ca.lote COLLATE utf8mb4_general_ci = p.lote COLLATE utf8mb4_general_ci
                        AND ca.estatus_lote = 'ACTIVO'
                  )
                  AND NOT EXISTS (
                      SELECT 1
                      FROM cardex_glp ci
                      WHERE ci.id_empresa = %s
                        AND ci.operacion = 'inicio_calefaccion'
                        AND ci.codigo_pedido IS NOT NULL
                        AND TRIM(ci.codigo_pedido) <> ''
                        AND ci.codigo_pedido COLLATE utf8mb4_general_ci = p.codigo_pedido COLLATE utf8mb4_general_ci
                  )
                  AND NOT EXISTS (
                      SELECT 1
                      FROM cardex_glp c
                      WHERE c.id_empresa = %s
                        AND TRIM(c.ubicacion) COLLATE utf8mb4_general_ci = TRIM(p.ubicacion) COLLATE utf8mb4_general_ci
                        AND (
                            (c.codigo_pedido IS NOT NULL AND TRIM(c.codigo_pedido) <> '' AND c.codigo_pedido COLLATE utf8mb4_general_ci = p.codigo_pedido COLLATE utf8mb4_general_ci)
                            OR (c.lote COLLATE utf8mb4_general_ci = p.lote COLLATE utf8mb4_general_ci AND c.fecha >= DATE(COALESCE(p.fecha_solicitud, p.fecha_registro)))
                        )
                        AND c.operacion = 'tanqueo'
                  )
                ORDER BY p.ubicacion;
            """
            cur.execute(
                query_aprobaciones,
                (emp_id, datos["nombre"] or "", emp_id, emp_id, emp_id)
            )
            registros_situacion2 = cur.fetchall()

            for reg in registros_situacion2:
                flujo_actual = str(reg.get("estatus_flujo") or "").strip().lower()
                if flujo_actual == "aprobado_webmaster":
                    estado_ui = "Aprobado (Esperando tanqueo físico)"
                elif flujo_actual == "enviado_auto":
                    estado_ui = "Enviado a proveedor (Esperando tanqueo físico)"
                elif flujo_actual == "pendiente_envio_auto":
                    estado_ui = "Pendiente envío automático a proveedor"
                else:
                    estado_ui = "En Trámite (Posible tanqueo adelantado)"

                fec_ref = reg.get("fecha_referencia")
                fec_str = (
                    fec_ref.strftime("%Y-%m-%d")
                    if hasattr(fec_ref, "strftime")
                    else (str(fec_ref)[:10] if fec_ref else "Desconocida")
                )

                datos["alertas_aprobaciones"].append(
                    f"📋 <b>Ubicación: {_esc_html(reg['ubicacion'])}</b>\n"
                    f"   • Código Pedido: {_esc_html(reg['codigo_pedido'])}\n"
                    f"   • Fecha Solicitud: {_esc_html(fec_str)}\n"
                    f"   • Estado: {_esc_html(estado_ui)}"
                )

        # -----------------------------------------------------------------
        # ENSAMBLAJE Y ENVÍO DE INFORMES DIARIOS A TELEGRAM (AISLAMIENTO LEY 1)
        # -----------------------------------------------------------------
        for emp_id, datos in alertas_por_empresa.items():
            if silenciar_sin_alertas and not datos.get("alertas_pedidos") and not datos.get("alertas_aprobaciones"):
                print(f"ℹ️ [{datos['nombre']}]: Sin novedades pendientes y modo silencioso activo.")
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

            if not destinatarios_unicos:
                print(f"⚠️ [{datos['nombre']} - NIT {emp_id}]: Sin destinatarios de Telegram vinculados.")
                continue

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
            enviados_ok = 0
            for chat_id in destinatarios_unicos:
                if enviar_telegram(chat_id, mensaje, token_telegram):
                    enviados_ok += 1

            print(
                f"📨 [{datos['nombre']} - NIT {emp_id}]: Informe diario enviado a "
                f"{enviados_ok}/{len(destinatarios_unicos)} destinatarios."
            )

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