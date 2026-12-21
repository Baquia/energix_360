# MÓDULO: TRANSPORTE_CARGA | SUBMÓDULO: VALIDACION_TERCEROS | CONDICIÓN: OBLIGATORIO | TIPO: 1
# app/blueprints/B_bp_validacion_terceros_carga.py
import json
import MySQLdb.cursors
from flask import Blueprint, render_template, request, redirect, url_for, flash, current_app, session
from itsdangerous import URLSafeTimedSerializer, SignatureExpired, BadSignature

from app import mysql

bp_validacion_terceros_carga = Blueprint('validacion_terceros_carga', __name__, url_prefix='/terceros_carga')


# ==============================================================================
# SEGURIDAD PÚBLICA: GENERACIÓN Y VERIFICACIÓN DE TOKENS TEMPORALES
# ==============================================================================
def generate_token(placa, nit_empresa):
    """Genera un token seguro en la URL con validez temporal para el tercero."""
    s = URLSafeTimedSerializer(current_app.config['SECRET_KEY'])
    return s.dumps({'placa': placa, 'nit_empresa': str(nit_empresa).strip()}, salt='terceros-token')


def verify_token(token, max_age=3600):
    """Verifica la firma del token (expira en 1 hora por defecto)."""
    s = URLSafeTimedSerializer(current_app.config['SECRET_KEY'])
    try:
        data = s.loads(token, salt='terceros-token', max_age=max_age)
        return data
    except (SignatureExpired, BadSignature):
        return None


def _obtener_captura_odometro_manual_tercero(cur, nit_empresa):
    """Consulta la configuración de odómetro manual de la empresa (aislamiento multi-tenant)."""
    if not nit_empresa:
        return True
    cur.execute(
        "SELECT funcionalidades_operador FROM empresas WHERE nit = %s LIMIT 1",
        (str(nit_empresa).strip(),)
    )
    row = cur.fetchone()
    if not row or row.get('funcionalidades_operador') is None or str(row.get('funcionalidades_operador')).strip() == '':
        return True
    raw_func = row['funcionalidades_operador']
    try:
        func_list = json.loads(raw_func) if isinstance(raw_func, str) else raw_func
        if not isinstance(func_list, list):
            return True
        return 'captura_odometro_manual' in func_list
    except Exception:
        return True


# ==============================================================================
# PASO 1: LECTOR/INGRESO DE PLACA Y VALIDACIÓN DE APTITUD OPERATIVA
# ==============================================================================
@bp_validacion_terceros_carga.route('/ingreso/<nit_empresa>', methods=['GET', 'POST'])
def ingreso_terceros(nit_empresa):
    """
    Punto de entrada público. Valida la placa contra la base de datos de la empresa,
    evalúa la aptitud operativa PESV y rutea al preoperacional o a la pantalla de bloqueo
    sin requerir captura fotográfica ni validaciones biométricas.
    """
    nit_limpio = str(nit_empresa or '').strip()
    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        cur.execute(
            "SELECT id, nit, nombre_comercial FROM empresas WHERE nit = %s LIMIT 1",
            (nit_limpio,)
        )
        empresa = cur.fetchone()

        if not empresa:
            return "Empresa no encontrada o NIT inválido en el QR.", 404

        if request.method == 'POST':
            placa = str(request.form.get('placa', '')).upper().strip()

            if not placa:
                flash("Por favor, ingrese la placa del vehículo.", "warning")
                return redirect(url_for('validacion_terceros_carga.ingreso_terceros', nit_empresa=nit_limpio))

            # Verificar vehículo en BD aislando estrictamente al inquilino (Ley 1)
            cur.execute(
                "SELECT * FROM vehiculos WHERE placa = %s AND id_empresa = %s LIMIT 1",
                (placa, nit_limpio)
            )
            vehiculo = cur.fetchone()

            if not vehiculo:
                flash(
                    f"El vehículo con placa {placa} no está registrado en la base de datos de {empresa['nombre_comercial']}.",
                    "danger"
                )
                return redirect(url_for('validacion_terceros_carga.ingreso_terceros', nit_empresa=nit_limpio))

            propiedad = str(vehiculo.get('propiedad', '')).strip().lower()

            if propiedad == 'propio':
                flash("ESTA NO ES SU RUTA, ACCESO DENEGADO. Por favor inicie sesión en la aplicación interna.", "danger")
                return redirect(url_for('validacion_terceros_carga.ingreso_terceros', nit_empresa=nit_limpio))

            # Extraer conductor asignado al vehículo tercero (aislado por empresa)
            cur.execute(
                "SELECT * FROM conductores_carga WHERE vehiculo_asignado = %s AND id_empresa = %s LIMIT 1",
                (placa, nit_limpio)
            )
            conductor = cur.fetchone() or {}
            conductor_nombre = conductor.get('nombre', 'NO ASIGNADO')

            # ==============================================================
            # EVALUACIÓN PESV Y ESTADO DOCUMENTAL
            # ==============================================================
            try:
                from app.utils import validar_aptitud_operativa, enviar_alerta_novedad_tercero
                resultado = validar_aptitud_operativa(conductor, vehiculo)
            except ImportError:
                print("⚠️ Motor validar_aptitud_operativa no importado, usando fallback.")
                resultado = {"apto": True, "bloqueos": [], "alertas": []}

            # Si el motor detecta novedades, despachar correo corporativo
            if not resultado.get('apto', True) or len(resultado.get('alertas', [])) > 0:
                try:
                    enviar_alerta_novedad_tercero(
                        empresa_id=nit_limpio,
                        empresa_nombre=empresa['nombre_comercial'],
                        placa=placa,
                        conductor_nombre=conductor_nombre,
                        novedades_lista=[b['mensaje'] for b in resultado.get('bloqueos', [])]
                    )
                except Exception as e:
                    print(f"Aviso envío alerta novedad tercero: {e}")

            # Generación de token temporal seguro para dar paso al formulario sin sesión interna
            token = generate_token(placa, nit_limpio)

            return render_template(
                'B_validacion_terceros_carga.html',
                empresa=empresa,
                placa=placa,
                mostrar_validacion=True,
                resultado_motor=resultado,
                token_acceso=token
            )

        return render_template(
            'B_validacion_terceros_carga.html',
            empresa=empresa,
            mostrar_validacion=False
        )
    finally:
        cur.close()


# ==============================================================================
# PASO 2: DILIGENCIAMIENTO PREOPERACIONAL EXTERNO
# ==============================================================================
@bp_validacion_terceros_carga.route('/preoperacional/<token>', methods=['GET'])
def preoperacional_publico(token):
    """
    Redirige al formulario preoperacional inyectando las variables requeridas
    tras validar la firma y vigencia del token temporal.
    """
    data_token = verify_token(token)
    if not data_token:
        return (
            "El enlace seguro ha expirado o es inválido. Por favor, escanee el código QR e inicie el proceso nuevamente.",
            403
        )

    placa = str(data_token.get('placa', '')).upper().strip()
    nit_empresa = str(data_token.get('nit_empresa', '')).strip()

    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        cur.execute(
            "SELECT id, nit, nombre_comercial FROM empresas WHERE nit = %s LIMIT 1",
            (nit_empresa,)
        )
        empresa = cur.fetchone()
        if not empresa:
            return "Empresa no encontrada o NIT inválido.", 404

        cur.execute(
            "SELECT * FROM vehiculos WHERE placa = %s AND id_empresa = %s LIMIT 1",
            (placa, nit_empresa)
        )
        vehiculo = cur.fetchone()
        if not vehiculo:
            return "Vehículo no encontrado o no pertenece a la empresa.", 404

        cur.execute(
            "SELECT id, nombre_ruta FROM rutas WHERE id_empresa = %s ORDER BY nombre_ruta ASC",
            (nit_empresa,)
        )
        rutas_disponibles = cur.fetchall()

        captura_odometro_manual = _obtener_captura_odometro_manual_tercero(cur, nit_empresa)

        cur.execute("""
            SELECT MAX(km) AS ultimo_km FROM (
                SELECT MAX(kilometraje_evento) AS km FROM bitacora_viajes_flotacarga WHERE placa = %s AND id_empresa = %s
                UNION
                SELECT MAX(kilometraje_inicial) AS km FROM inspeccion_preoperacional WHERE placa_vehiculo = %s AND id_empresa = %s
                UNION
                SELECT MAX(km_hora_tanqueo) AS km FROM autorizaciones_tanqueo_flota WHERE placa = %s AND id_empresa = %s
            ) AS sub
        """, (placa, nit_empresa, placa, nit_empresa, placa, nit_empresa))
        row_km = cur.fetchone()
        ultimo_km = round(float(row_km['ultimo_km']), 2) if row_km and row_km.get('ultimo_km') is not None else 0.0
    finally:
        cur.close()

    nombre_aliado = f"Conductor Aliado ({placa})"
    session['placa_prelogueada'] = placa
    session['empresa_id'] = nit_empresa
    session['nit'] = nit_empresa
    session['empresa'] = empresa['nombre_comercial']
    session['nombre'] = nombre_aliado
    session['usuario_id'] = -1  # ID Dummy/Fantasma para identificar al tercero
    session['es_tercero'] = True  # Bandera de aislamiento estricto para terceros

    return render_template(
        'C_preoperacional_tc.html',
        vehiculo=vehiculo,
        rutas=rutas_disponibles,
        nombre=nombre_aliado,
        usuario=nombre_aliado,
        nombre_conductor=nombre_aliado,
        nit=nit_empresa,
        empresa=empresa['nombre_comercial'],
        vista_auditoria=False,
        es_tercero=True,
        ultimo_km=ultimo_km,
        captura_odometro_manual=captura_odometro_manual
    )


# ==============================================================================
# PASO 3: CONFIRMACIÓN Y PANTALLA DE SALIDA SEGURA (SIN ACCESO AL SISTEMA)
# ==============================================================================
@bp_validacion_terceros_carga.route('/exito_preoperacional/<consecutivo>/<placa>', methods=['GET'])
def exito_preoperacional(consecutivo, placa):
    """
    Pantalla de salida externa y segura para conductores de carga aliados (terceros).
    Confirma el registro y dictamen sin dar acceso a ninguna funcionalidad del sistema interno.
    """
    return render_template(
        'B_exito_preoperacional_tercero.html',
        consecutivo=consecutivo,
        placa=placa
    )