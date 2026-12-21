# MÓDULO: GAS | SUBMÓDULO: CRON_REPORTE_SEMANAL_GLP | CONDICIÓN: OBLIGATORIO | TIPO: 1
# -*- coding: utf-8 -*-
import os
import sys
import ssl
import json
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.utils import make_msgid, formatdate
from datetime import datetime, timedelta
import MySQLdb
import MySQLdb.cursors
from dotenv import load_dotenv

# Garantizar resolución del paquete local `app` y del `.env` al ejecutarse desde cron o terminal
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

RUTA_ENV_PROYECTO = os.path.join(BASE_DIR, ".env")
if os.path.isfile(RUTA_ENV_PROYECTO):
    load_dotenv(RUTA_ENV_PROYECTO, override=False)
else:
    load_dotenv()

from app import obtener_config_bd_entorno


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


def _usuario_autorizado_reporte_glp(row_usr):
    """
    Valida si el usuario es controlador GLP o un `administrador_operaciones`
    con el módulo granular `controlador_glp` habilitado.
    """
    perfil_low = str(row_usr.get("perfil") or "").strip().lower()
    if perfil_low in ("controlador_glp", "supervisor_gas", "controlador_gas"):
        return True
    if perfil_low == "administrador_operaciones":
        mods_usr = _parsear_lista_json_segura(row_usr.get("modulos_habilitados_usuario"))
        if mods_usr.intersection({"controlador_glp", "supervisor_gas", "controlador_gas"}):
            return True
    return False


def generar_reporte_semanal():
    if os.path.isfile(RUTA_ENV_PROYECTO):
        load_dotenv(RUTA_ENV_PROYECTO, override=False)
    else:
        load_dotenv()

    cfg_bd = obtener_config_bd_entorno(cargar_env=False)

    print(
        f"🚀 INICIANDO REPORTE SEMANAL GLP: {datetime.now()} "
        f"| ENTORNO: {cfg_bd['entorno'].upper()} | BD: {cfg_bd['db']}"
    )

    # Credenciales SMTP desde variables de entorno (.env / os.environ)
    EMAIL_HOST = os.environ.get('EMAIL_HOST', 'smtp.gmail.com').strip()
    try:
        EMAIL_PORT = int(str(os.environ.get('EMAIL_PORT', '587')).strip())
    except (TypeError, ValueError):
        EMAIL_PORT = 587
    EMAIL_USER = (os.environ.get('EMAIL_USER') or '').strip()
    EMAIL_PASS = (os.environ.get('EMAIL_PASS') or '').strip()
    EMAIL_FROM = (
        os.environ.get('EMAIL_FROM')
        or f"BQA-ONE - Gestión Energética <{EMAIL_USER}>"
    ).strip()
    EMAIL_ADMIN = (os.environ.get('EMAIL_ADMIN') or EMAIL_USER).strip()

    if not EMAIL_USER or not EMAIL_PASS:
        print(
            f"❌ Error: No se encontraron credenciales SMTP (EMAIL_USER / EMAIL_PASS) "
            f"en {RUTA_ENV_PROYECTO} / os.environ."
        )
        return

    # Ventana de Tiempo (Día 1 del mes correspondiente a ayer hasta ayer; seguro si corre día 1)
    hoy = datetime.now()
    fecha_fin = (hoy - timedelta(days=1)).date()
    fecha_inicio = fecha_fin.replace(day=1)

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
        # Saneamiento de snapshot InnoDB (Ley 5)
        conn.commit()
        cur = conn.cursor(MySQLdb.cursors.DictCursor)

        cur.execute("SHOW COLUMNS FROM usuarios LIKE 'modulos_habilitados_usuario'")
        tiene_col_modulos_usr = bool(cur.fetchone())

        cur.execute("SELECT DISTINCT id_empresa, empresa FROM cardex_glp WHERE estatus_lote = 'ACTIVO'")
        empresas = cur.fetchall()

        for emp in empresas:
            emp_id = emp['id_empresa']
            emp_nombre = emp['empresa']

            if tiene_col_modulos_usr:
                cur.execute("""
                    SELECT TRIM(email) AS email, perfil, modulos_habilitados_usuario
                    FROM usuarios
                    WHERE empresa_id = %s
                      AND LOWER(TRIM(perfil)) IN (
                          'controlador_glp',
                          'supervisor_gas',
                          'controlador_gas',
                          'administrador_operaciones'
                      )
                      AND email IS NOT NULL
                      AND TRIM(email) != ''
                """, (emp_id,))
            else:
                cur.execute("""
                    SELECT TRIM(email) AS email, perfil
                    FROM usuarios
                    WHERE empresa_id = %s
                      AND LOWER(TRIM(perfil)) IN ('controlador_glp', 'supervisor_gas', 'controlador_gas')
                      AND email IS NOT NULL
                      AND TRIM(email) != ''
                """, (emp_id,))

            destinatarios = []
            for row in cur.fetchall():
                if _usuario_autorizado_reporte_glp(row):
                    em = str(row.get('email') or '').strip()
                    if em and '@' in em and em not in destinatarios:
                        destinatarios.append(em)

            # A) Ranking de consumo
            cur.execute("""
                SELECT ubicacion, MAX(kg_pollito) as max_kg_pollito
                FROM cardex_glp
                WHERE id_empresa = %s AND estatus_lote = 'ACTIVO' AND fecha BETWEEN %s AND %s
                GROUP BY ubicacion
                ORDER BY max_kg_pollito DESC
            """, (emp_id, fecha_inicio, fecha_fin))
            ranking = cur.fetchall()

            # B) Costos Acumulados
            cur.execute("""
                SELECT ubicacion, SUM(COALESCE(precio_total, 0)) as costo_total
                FROM cardex_glp
                WHERE id_empresa = %s AND estatus_lote = 'ACTIVO' AND fecha BETWEEN %s AND %s
                GROUP BY ubicacion
                ORDER BY costo_total DESC
            """, (emp_id, fecha_inicio, fecha_fin))
            costos = cur.fetchall()
            total_costo_empresa = sum([(c['costo_total'] or 0) for c in costos])

            # C) Auditoría Multi-Tenant (Estricto WHERE id_empresa y exclusión de pedidos anulados/cerrados)
            cur.execute("""
                SELECT c.fecha, c.ubicacion, c.estatus_lote, c.codigo_pedido, c.operacion
                FROM cardex_glp c
                INNER JOIN (
                    SELECT ubicacion, MAX(id) AS ultimo_id
                    FROM cardex_glp
                    WHERE id_empresa = %s AND estatus_lote = 'ACTIVO'
                      AND operacion IN ('inicio_calefaccion', 'consumo')
                      AND codigo_pedido IS NOT NULL AND TRIM(codigo_pedido) <> ''
                      AND fecha BETWEEN %s AND %s
                    GROUP BY ubicacion
                ) ult ON c.id = ult.ultimo_id
                WHERE c.id_empresa = %s
                  AND NOT EXISTS (
                    SELECT 1 FROM cardex_glp t
                    WHERE t.codigo_pedido = c.codigo_pedido
                      AND t.ubicacion = c.ubicacion
                      AND t.operacion = 'tanqueo'
                      AND t.id_empresa = %s
                  )
                  AND NOT EXISTS (
                    SELECT 1 FROM pedidos_gas_glp p_chk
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
            """, (emp_id, fecha_inicio, fecha_fin, emp_id, emp_id))
            auditoria = cur.fetchall()

            if destinatarios or ranking or costos or auditoria:
                _enviar_correo(
                    emp_nombre, fecha_inicio, fecha_fin, ranking, costos,
                    total_costo_empresa, auditoria, destinatarios,
                    EMAIL_HOST, EMAIL_PORT, EMAIL_USER, EMAIL_PASS, EMAIL_FROM, EMAIL_ADMIN
                )

        print("✅ Ejecución de reportes semanales finalizada.")

    except Exception as e:
        print(f"❌ Error crítico en el reporte semanal: {e}")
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


def _enviar_correo(empresa, f_ini, f_fin, ranking, costos, total_costo, auditoria, destinatarios, e_host, e_port, e_user, e_pass, e_from, e_admin):
    html_ranking = ""
    for idx, r in enumerate(ranking, 1):
        valor_kg = r['max_kg_pollito'] or 0
        html_ranking += f"<tr><td style='padding:10px; border-bottom:1px solid #eee;'>#{idx}</td><td style='padding:10px; border-bottom:1px solid #eee;'>{r['ubicacion']}</td><td style='padding:10px; border-bottom:1px solid #eee; font-weight:bold; color:#015249;'>{valor_kg:.4f}</td></tr>"
    if not html_ranking:
        html_ranking = "<tr><td colspan='3' style='padding:15px; text-align:center; color:#666;'>No hay datos de consumo en este periodo.</td></tr>"

    html_costos = ""
    for c in costos:
        valor_costo = c['costo_total'] or 0
        html_costos += f"<tr><td style='padding:10px; border-bottom:1px solid #eee;'>{c['ubicacion']}</td><td style='padding:10px; border-bottom:1px solid #eee; text-align:right;'>${valor_costo:,.0f}</td></tr>"
    if not html_costos:
        html_costos = "<tr><td colspan='2' style='padding:15px; text-align:center; color:#666;'>No hay registros de costos.</td></tr>"

    html_audit = ""
    for a in auditoria:
        html_audit += f"<tr><td style='padding:10px; border-bottom:1px solid #eee;'>{a['fecha']}</td><td style='padding:10px; border-bottom:1px solid #eee;'>{a['ubicacion']}</td><td style='padding:10px; border-bottom:1px solid #eee; font-weight:bold; color:#d9534f;'>{a['codigo_pedido']}</td><td style='padding:10px; border-bottom:1px solid #eee; color:#f59e0b;'>{a['operacion']}</td></tr>"
    if not html_audit:
        html_audit = "<tr><td colspan='4' style='padding:15px; text-align:center; color:#10b981; font-weight:bold;'>✅ Todos los tanqueos solicitados están registrados al día.</td></tr>"

    cuerpo_html = f"""
    <!DOCTYPE html>
    <html>
    <body style="font-family: 'Segoe UI', Arial, sans-serif; background-color: #f4f7f6; padding: 20px; margin: 0;">
        <div style="max-width: 700px; margin: 0 auto; background: white; border-radius: 12px; box-shadow: 0 4px 15px rgba(0,0,0,0.05); overflow: hidden;">
            <div style="background-color: #015249; color: white; padding: 30px; text-align: center;">
                <h2 style="margin: 0; font-size: 24px; font-weight: 700;">Reporte Operativo Semanal GLP</h2>
                <p style="margin: 8px 0 0 0; opacity: 0.9; font-size: 15px;">{empresa} | {f_ini.strftime('%d/%m/%Y')} al {f_fin.strftime('%d/%m/%Y')}</p>
            </div>

            <div style="padding: 30px;">
                <h3 style="color: #015249; border-bottom: 2px solid #015249; padding-bottom: 8px; margin-bottom: 5px;">A. Ranking de Consumo</h3>
                <p style="font-size: 13px; color: #666; margin-bottom: 15px;">Granjas ordenadas de mayor a menor consumo (kg/ave) en lotes activos durante el periodo.</p>
                <table style="width: 100%; border-collapse: collapse; font-size: 14px; margin-bottom: 35px;">
                    <tr style="background-color: #f8f9fa; text-align: left; border-bottom: 2px solid #ddd;">
                        <th style="padding: 12px;">Posición</th><th style="padding: 12px;">Granja</th><th style="padding: 12px;">Kg / Ave</th>
                    </tr>
                    {html_ranking}
                </table>

                <h3 style="color: #015249; border-bottom: 2px solid #015249; padding-bottom: 8px; margin-bottom: 5px;">B. Costos e Inversión</h3>
                <p style="font-size: 13px; color: #666; margin-bottom: 15px;">Costos acumulados por tanqueos y consumos liquidados en el periodo.</p>
                <table style="width: 100%; border-collapse: collapse; font-size: 14px; margin-bottom: 35px;">
                    <tr style="background-color: #f8f9fa; text-align: left; border-bottom: 2px solid #ddd;">
                        <th style="padding: 12px;">Granja</th><th style="padding: 12px; text-align: right;">Costo ($)</th>
                    </tr>
                    {html_costos}
                    <tr style="background-color: #e8f5e9; border-top: 2px solid #015249;">
                        <td style="padding: 15px; font-weight: bold; color: #015249;">TOTAL INVERSIÓN EMPRESA</td>
                        <td style="padding: 15px; text-align: right; font-weight: bold; font-size: 18px; color: #015249;">${total_costo:,.0f}</td>
                    </tr>
                </table>

                <h3 style="color: #015249; border-bottom: 2px solid #015249; padding-bottom: 8px; margin-bottom: 5px;">C. Auditoría de Tanqueos en Tránsito</h3>
                <p style="font-size: 13px; color: #666; margin-bottom: 15px;">Operaciones que cuentan con código de pedido asignado, pero aún no registran el ingreso físico (Tanqueo) en la plataforma.</p>
                <table style="width: 100%; border-collapse: collapse; font-size: 14px; margin-bottom: 10px;">
                    <tr style="background-color: #f8f9fa; text-align: left; border-bottom: 2px solid #ddd;">
                        <th style="padding: 12px;">Fecha Op.</th><th style="padding: 12px;">Ubicación</th><th style="padding: 12px;">Código Pedido</th><th style="padding: 12px;">Última Actividad</th>
                    </tr>
                    {html_audit}
                </table>
            </div>

            <div style="background-color: #1f2937; color: #9ca3af; padding: 20px; text-align: center; font-size: 12px;">
                Este es un informe generado automáticamente.<br>
                <strong>BQA-ONE - Equipo de Gestión Energética</strong>
            </div>
        </div>
    </body>
    </html>
    """

    try:
        msg = MIMEMultipart()
        msg["Subject"] = f"📊 Reporte Semanal GLP - {empresa}"
        msg["From"] = e_from

        to_emails = destinatarios if destinatarios else []
        msg["To"] = ", ".join(to_emails) if to_emails else e_admin

        msg["Message-ID"] = make_msgid()
        msg["Date"] = formatdate(localtime=True)
        msg.attach(MIMEText(cuerpo_html, "html", "utf-8"))

        all_recipients = list(set(to_emails + ([e_admin] if e_admin else [])))
        contexto_ssl = ssl.create_default_context()

        if int(e_port) == 465:
            with smtplib.SMTP_SSL(e_host, int(e_port), timeout=15, context=contexto_ssl) as server:
                server.login(e_user, e_pass)
                server.sendmail(e_user, all_recipients, msg.as_string())
        else:
            with smtplib.SMTP(e_host, int(e_port), timeout=15) as server:
                server.ehlo()
                server.starttls(context=contexto_ssl)
                server.ehlo()
                server.login(e_user, e_pass)
                server.sendmail(e_user, all_recipients, msg.as_string())

        print(f"📧 Correo enviado exitosamente para {empresa}.")
    except Exception as e:
        print(f"⛔ Error enviando correo para {empresa}: {e}")


if __name__ == "__main__":
    generar_reporte_semanal()