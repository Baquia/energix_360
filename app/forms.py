# MÓDULO: UNIVERSAL | SUBMÓDULO: FORMULARIOS | CONDICIÓN: OBLIGATORIO | TIPO: 1
# app/forms.py
from flask_wtf import FlaskForm
from wtforms import StringField, PasswordField, SelectField
from wtforms.validators import InputRequired


class LoginForm(FlaskForm):
    cedula = StringField('Cédula', validators=[InputRequired()])
    password = PasswordField('Contraseña', validators=[InputRequired()])
    empresa = SelectField('Empresa', choices=[], validators=[InputRequired()])


class RegistroUsuarioForm(FlaskForm):
    nombre = StringField('Nombre', validators=[InputRequired()])
    cedula = StringField('Cédula', validators=[InputRequired()])
    empresa_id = StringField('Empresa ID', validators=[InputRequired()])
    tipo = SelectField('Tipo', choices=[('cliente', 'cliente'), ('webmaster', 'webmaster')])
    clase = SelectField('Clase', choices=[('op', 'op'), ('admin', 'admin')])
    rol = SelectField('Rol', choices=[
        # --- ROL ADMINISTRATIVO CON PERMISOS GRANULARES (HUB DE OPERACIONES) ---
        ('administrador_operaciones', 'administrador_operaciones'),
        ('admin_general', 'admin_general'),
        # --- PAQUETE FLOTA-CARGA ---
        ('controlador_flotacarga', 'controlador_flotacarga'),
        ('gestor_flotacarga', 'gestor_flotacarga'),
        ('controlador_mantenimiento_flota', 'controlador_mantenimiento_flota'),
        ('controlador_pesv', 'controlador_pesv'),
        ('operador_flotacarga', 'operador_flotacarga'),
        # --- PAQUETE WMS (BODEGAS) ---
        ('controlador_bodegas', 'controlador_bodegas'),
        ('controlador_logistica', 'controlador_logistica'),
        ('operador_bodegas', 'operador_bodegas'),
        ('verificador_bodegas', 'verificador_bodegas'),
        # --- PAQUETE MANTENIMIENTO ---
        ('controlador_mantenimiento', 'controlador_mantenimiento'),
        ('operador_mantenimiento', 'operador_mantenimiento'),
        # --- ROLES CORPORATIVOS Y SERVICIOS ENERGÉTICOS INDEPENDIENTES ---
        ('clientes_op_gas', 'clientes_op_gas'),
        ('clientes_op_electricidad', 'clientes_op_electricidad'),
        ('clientes_op_vehiculos', 'clientes_op_vehiculos'),
        ('clientes_admin_gas', 'clientes_admin_gas'),
        ('clientes_admin_electricidad', 'clientes_admin_electricidad'),
        ('clientes_admin_vehiculos', 'clientes_admin_vehiculos'),
        ('webmaster_op_gas', 'webmaster_op_gas'),
        ('webmaster_op_electricidad', 'webmaster_op_electricidad'),
        ('webmaster_op_vehiculos', 'webmaster_op_vehiculos'),
        ('webmaster_admin_gas', 'webmaster_admin_gas'),
        ('webmaster_admin_electricidad', 'webmaster_admin_electricidad'),
        ('webmaster_admin_vehiculos', 'webmaster_admin_vehiculos')
    ])
    password = PasswordField('Contraseña', validators=[InputRequired()])