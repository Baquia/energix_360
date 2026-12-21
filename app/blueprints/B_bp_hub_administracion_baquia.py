# MÓDULO: ADMINISTRACION | SUBMÓDULO: HUB_BAQUIA | CONDICIÓN: OBLIGATORIO | TIPO: 1
# app/blueprints/B_bp_hub_administracion_baquia.py
from flask import Blueprint, render_template, session, redirect, url_for, flash
from app.utils import login_required_custom

B_bp_hub_administracion_baquia = Blueprint('B_bp_hub_administracion_baquia', __name__)


def _obtener_modulos_administracion():
    """
    Arquitectura Data-Driven: Matriz de submódulos asignados a la administración
    interna de Baquía-ems SAS. Marca con endpoint=None y estado='proximamente'
    los módulos administrativos retirados para evitar BuildError en Flask.
    """
    return [
        {
            "categoria": "HERRAMIENTAS DE CONTROL Y GESTIÓN",
            "color": "primary",
            "modulos": [
                {
                    "nombre": "Nómina y RRHH",
                    "endpoint": None,
                    "icono": "👥",
                    "descripcion": "Gestión de personal, control de asistencia y nómina interna.",
                    "estado": "proximamente"
                },
                {
                    "nombre": "Contabilidad y Finanzas",
                    "endpoint": None,
                    "icono": "📊",
                    "descripcion": "Balances, registros contables y estados financieros.",
                    "estado": "proximamente"
                },
                {
                    "nombre": "Facturación y Cartera",
                    "endpoint": None,
                    "icono": "🧾",
                    "descripcion": "Emisión de facturas electrónicas y control de cuentas por cobrar.",
                    "estado": "proximamente"
                },
                {
                    "nombre": "Gestión de Ventas",
                    "endpoint": None,
                    "icono": "📈",
                    "descripcion": "Gestión comercial corporativa, cotizaciones y CRM de clientes.",
                    "estado": "proximamente"
                }
            ]
        },
        {
            "categoria": "MÓDULOS OPERATIVOS EN PISO",
            "color": "dark",
            "modulos": [
                {
                    "nombre": "Operador Contable",
                    "endpoint": None,
                    "icono": "📉",
                    "descripcion": "Ingreso de registros diarios y causaciones contables.",
                    "estado": "proximamente"
                },
                {
                    "nombre": "Operador de Facturación",
                    "endpoint": None,
                    "icono": "🖨️",
                    "descripcion": "Generación operativa de pre-facturas y notas.",
                    "estado": "proximamente"
                },
                {
                    "nombre": "Operador de Ventas",
                    "endpoint": None,
                    "icono": "🛒",
                    "descripcion": "Ejecución comercial y registro de cotizaciones en piso.",
                    "estado": "proximamente"
                }
            ]
        }
    ]


@B_bp_hub_administracion_baquia.route('/hub_administracion_baquia.html')
@login_required_custom
def hub_administracion():
    perfil = str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower()
    empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()

    if empresa_id != '901811727':
        flash("Acceso denegado: Este hub es de uso exclusivo interno de Baquía-ems SAS.", "danger")
        return redirect(url_for('index'))

    perfiles_autorizados = {
        'gerente_bqa',
        'webmaster',
        'webmaster_admin',
        'admin_general',
        'webmaster_administrador_baquia',
        'controlador_recurso_humano',
        'controlador_contabilidad',
        'controlador_facturacion',
        'controlador_ventas',
        'operador_contable',
        'operador_facturacion',
        'operador_ventas'
    }

    if perfil not in perfiles_autorizados:
        flash("Acceso denegado: Tu perfil no tiene autorización para acceder a este Hub.", "danger")
        return redirect(url_for('index'))

    modulos_admin = _obtener_modulos_administracion()
    nombre_usr = session.get('nombre', 'Usuario')

    return render_template(
        'B_hub_administracion_baquia.html',
        nombre=nombre_usr,
        usuario=nombre_usr,
        empresa=session.get('empresa', 'Baquía-ems SAS'),
        nit=empresa_id,
        modulos_admin=modulos_admin
    )


@B_bp_hub_administracion_baquia.after_request
def aplicar_cabeceras_anticache_hub_admin(response):
    content_type = response.headers.get('Content-Type', '')
    if 'text/html' in content_type:
        response.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        response.headers['Pragma'] = 'no-cache'
        response.headers['Expires'] = '0'
    return response
