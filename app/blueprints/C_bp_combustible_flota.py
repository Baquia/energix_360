# MÓDULO: TRANSPORTE_CARGA | SUBMÓDULO: COMBUSTIBLE_FLOTA | CONDICIÓN: OPCIONAL | TIPO: 2
# app/blueprints/C_bp_combustible_flota.py
import os
import json
import time
import uuid
import base64
from datetime import datetime

import MySQLdb
import MySQLdb.cursors
from flask import (
    Blueprint,
    render_template,
    session,
    redirect,
    url_for,
    request,
    flash,
    current_app
)

from app import mysql
from app.utils import login_required_custom

bp_combustible_flota = Blueprint('combustible_flota', __name__)


# ==============================================================================
# HELPER DE AUDITORÍA GLOBAL BQA-ONE (ESQUEMA ESTRICTO LEY 8)
# ==============================================================================
def _registrar_auditoria_combustible(cur, empresa_id, empresa_nombre, usuario_id, usuario_nombre, datos_operacion):
    """
    Registra atómicamente toda inserción de combustible en la tabla oficial
    `registro_operaciones_bqa_one` cumpliendo estrictamente con la Ley 8.
    """
    emp_id_str = str(empresa_id or session.get('empresa_id') or session.get('nit') or '0').strip()
    emp_nom = str(empresa_nombre or session.get('empresa') or '').strip()
    usr_nom = str(usuario_nombre or session.get('nombre') or '').strip()
    ced_usr = str(session.get('cedula') or '').strip()

    if (not ced_usr or ced_usr == 'N/A' or not usr_nom) and usuario_id and emp_id_str != '0':
        cur.execute(
            "SELECT cedula, nombre FROM usuarios WHERE id = %s AND empresa_id = %s LIMIT 1",
            (usuario_id, emp_id_str)
        )
        row_u = cur.fetchone()
        if row_u:
            if isinstance(row_u, dict):
                if not ced_usr or ced_usr == 'N/A':
                    ced_usr = str(row_u.get('cedula') or '').strip()
                if not usr_nom:
                    usr_nom = str(row_u.get('nombre') or '').strip()
            else:
                if not ced_usr or ced_usr == 'N/A':
                    ced_usr = str(row_u[0] or '').strip()
                if not usr_nom and len(row_u) > 1:
                    usr_nom = str(row_u[1] or '').strip()

    if (not emp_nom or emp_nom == 'Sistema') and emp_id_str != '0':
        cur.execute("SELECT nombre_comercial FROM empresas WHERE nit = %s LIMIT 1", (emp_id_str,))
        row_e = cur.fetchone()
        if row_e:
            emp_nom = str(
                row_e['nombre_comercial'] if isinstance(row_e, dict) else row_e[0] or ''
            ).strip()

    payload = json.dumps(datos_operacion, ensure_ascii=False, default=str)

    cur.execute("""
        INSERT INTO registro_operaciones_bqa_one
        (empresa, empresa_id, backend_emisor, backend, datos, usuario, cedula)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
    """, (
        emp_nom or 'Sistema',
        emp_id_str,
        'C_bp_combustible_flota.py',
        'combustible_flota',
        payload,
        usr_nom or 'Sistema',
        ced_usr or 'N/A'
    ))


def _guardar_imagen_fisica(base64_data, prefijo, placa):
    """Decodifica evidencia Base64 y la almacena en la carpeta estática de vouchers."""
    if base64_data and ',' in base64_data:
        try:
            header, encoded = base64_data.split(',', 1)
            data = base64.b64decode(encoded)

            base_static = current_app.static_folder or os.path.join(current_app.root_path, 'static')
            upload_folder = os.path.join(base_static, 'uploads', 'vouchers')
            os.makedirs(upload_folder, exist_ok=True)

            ext = 'png' if 'image/png' in header else 'jpg'
            placa_limpia = ''.join(ch for ch in str(placa).upper() if ch.isalnum()) or 'VH'
            filename = f"{prefijo}_{placa_limpia}_{uuid.uuid4().hex[:8]}.{ext}"
            filepath = os.path.join(upload_folder, filename)

            with open(filepath, 'wb') as f:
                f.write(data)

            return f"uploads/vouchers/{filename}", filepath
        except Exception as e:
            print(f"Error procesando imagen {prefijo}: {e}")
    return None, None


def _limpiar_archivos_fisicos(rutas_absolutas):
    """Elimina archivos huérfanos en caso de reversión definitiva de la transacción."""
    for ruta in rutas_absolutas:
        if ruta and os.path.isfile(ruta):
            try:
                os.remove(ruta)
            except Exception:
                pass


# ==============================================================================
# RUTA PRINCIPAL: REGISTRO DE COMBUSTIBLE DE FLOTA (GET / POST)
# ==============================================================================
@bp_combustible_flota.route('/combustible', methods=['GET', 'POST'])
@login_required_custom
def registrar_combustible():
    empresa_id = session.get('empresa_id') or session.get('nit')
    if not empresa_id:
        flash("Sesión de empresa no válida. Inicie sesión nuevamente.", "danger")
        return redirect(url_for('index'))

    if request.method == 'POST':
        # SEGURIDAD: Priorizar la placa prelogueada en sesión sobre la enviada en el formulario
        placa_session = session.get('placa_prelogueada')
        placa = (
            str(placa_session).upper().strip()
            if placa_session
            else str(request.form.get('placa', '')).upper().strip()
        )

        tipo_combustible = request.form.get('tipo_combustible', '').strip()
        fecha_tanqueo = request.form.get('fecha_tanqueo', '').strip()
        kilometraje = request.form.get('kilometraje', '').strip()
        galones = request.form.get('galones', '').strip()
        valor_total = request.form.get('valor_total', '').strip()

        usuario_id = session.get('usuario_id')
        nombre_operador = session.get('nombre', 'Operador')
        empresa_nombre = session.get('empresa', 'Empresa')

        latitud = request.form.get('latitud') or None
        longitud = request.form.get('longitud') or None

        if not all([placa, tipo_combustible, fecha_tanqueo, kilometraje, galones, valor_total]):
            flash("Por favor, complete todos los campos obligatorios.", "danger")
            return redirect(url_for('combustible_flota.registrar_combustible'))

        evidencias_procesadas = False
        foto_voucher_path = None
        foto_selfie_path = None
        firma_path = None
        archivos_escritos = []

        # Transacción blindada con Bloqueo Pesimista (FOR UPDATE) y Retry/Backoff (Ley 5)
        for intento in range(3):
            cur = None
            try:
                cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

                # CANDADO MULTI-TENANT + BLOQUEO PESIMISTA (Leyes 1 y 5)
                cur.execute(
                    "SELECT id FROM vehiculos WHERE placa = %s AND id_empresa = %s FOR UPDATE",
                    (placa, empresa_id)
                )
                vehiculo = cur.fetchone()

                if not vehiculo:
                    mysql.connection.rollback()
                    _limpiar_archivos_fisicos(archivos_escritos)
                    flash("El vehículo seleccionado no es válido o no pertenece a su empresa.", "danger")
                    return redirect(url_for('combustible_flota.registrar_combustible'))

                # Procesar evidencias gráficas una sola vez tras validar pertenencia multi-tenant
                if not evidencias_procesadas:
                    foto_voucher_path, abs_v = _guardar_imagen_fisica(
                        request.form.get('foto_voucher_base64', ''), 'voucher', placa
                    )
                    foto_selfie_path, abs_s = _guardar_imagen_fisica(
                        request.form.get('foto_selfie_base64', ''), 'selfie', placa
                    )
                    firma_path, abs_f = _guardar_imagen_fisica(
                        request.form.get('firma_grafica_base64', ''), 'firma', placa
                    )
                    archivos_escritos = [p for p in (abs_v, abs_s, abs_f) if p]
                    evidencias_procesadas = True

                cur.execute("""
                    INSERT INTO vehiculos_combustible_flota (
                        id_empresa, empresa, placa, tipo_combustible, fecha_tanqueo,
                        kilometraje_actual, galones, valor_total, id_operador, nombre_operador,
                        foto_voucher_path, foto_selfie_path, firma_path, latitud, longitud
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """, (
                    empresa_id,
                    empresa_nombre,
                    placa,
                    tipo_combustible,
                    fecha_tanqueo,
                    kilometraje,
                    galones,
                    valor_total,
                    usuario_id,
                    nombre_operador,
                    foto_voucher_path,
                    foto_selfie_path,
                    firma_path,
                    latitud,
                    longitud
                ))
                id_tanqueo = cur.lastrowid

                # AUDITORÍA GLOBAL OBLIGATORIA EN LA MISMA TRANSACCIÓN (Ley 8)
                _registrar_auditoria_combustible(
                    cur,
                    empresa_id,
                    empresa_nombre,
                    usuario_id,
                    nombre_operador,
                    {
                        "accion": "REGISTRAR_COMBUSTIBLE_FLOTA",
                        "id_registro": id_tanqueo,
                        "placa": placa,
                        "tipo_combustible": tipo_combustible,
                        "fecha_tanqueo": fecha_tanqueo,
                        "kilometraje_actual": kilometraje,
                        "galones": galones,
                        "valor_total": valor_total,
                        "foto_voucher_path": foto_voucher_path,
                        "foto_selfie_path": foto_selfie_path,
                        "firma_path": firma_path,
                        "latitud": latitud,
                        "longitud": longitud
                    }
                )

                mysql.connection.commit()
                flash("Registro de tanqueo guardado exitosamente.", "success")
                return redirect(url_for('router_universal', modulo='flota'))

            except MySQLdb.OperationalError as e:
                mysql.connection.rollback()
                if e.args and e.args[0] in (1213, 1205) and intento < 2:
                    time.sleep(0.4 * (intento + 1))
                    continue
                _limpiar_archivos_fisicos(archivos_escritos)
                flash(f"Error de concurrencia al guardar el registro: {str(e)}", "danger")
                return redirect(url_for('combustible_flota.registrar_combustible'))
            except Exception as e:
                mysql.connection.rollback()
                if ('1213' in str(e) or 'deadlock' in str(e).lower() or 'lock wait timeout' in str(e).lower()) and intento < 2:
                    time.sleep(0.4 * (intento + 1))
                    continue
                _limpiar_archivos_fisicos(archivos_escritos)
                flash(f"Error al guardar el registro: {str(e)}", "danger")
                return redirect(url_for('combustible_flota.registrar_combustible'))
            finally:
                if cur:
                    cur.close()

        _limpiar_archivos_fisicos(archivos_escritos)
        flash("No fue posible registrar el tanqueo por alta concurrencia. Intente nuevamente.", "danger")
        return redirect(url_for('combustible_flota.registrar_combustible'))

    # MÉTODO GET: Cargar vehículos del inquilino para el selector (Aislamiento Multi-Tenant Ley 1)
    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        cur.execute(
            "SELECT placa, referencia FROM vehiculos WHERE id_empresa = %s ORDER BY placa ASC",
            (empresa_id,)
        )
        vehiculos_db = cur.fetchall()
    finally:
        cur.close()

    nombre_usuario = session.get('nombre', 'Operador')
    nit_activo = str(session.get('nit') or empresa_id or '').strip()

    return render_template(
        'C_combustible_flota.html',
        vehiculos=vehiculos_db,
        usuario=nombre_usuario,
        nombre=nombre_usuario,
        empresa=session.get('empresa', 'Empresa'),
        nit=nit_activo,
        hoy=datetime.now().strftime('%Y-%m-%d'),
        placa_prelogueada=session.get('placa_prelogueada')
    )