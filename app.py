
import hashlib
import json
import os
import platform
import shutil
import socket
import sys
import threading
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple
from flask import Flask, jsonify, request

# ==============================================================================
# C-PRO-FRACTAL - ETAPA 1: NUCLEO BASE DE ESTRUCTURA, RUTAS Y DIAGNOSTICO
# ==============================================================================
# Modulo base de la Etapa 1 del motor C-Pro-Fractal.
# Responsabilidades de esta etapa:
#   1. Definir constantes, rutas y perfiles del proyecto.
#   2. Construir y validar la jerarquia de carpetas del sistema.
#   3. Comprobar permisos de lectura, escritura y ejecucion/acceso seguro.
#   4. Registrar eventos estructurados en archivos de log rotativos simples.
#   5. Guardar y leer snapshots de estado en formato JSON.
#   6. Exponer endpoints HTTP limpios para inspeccionar y verificar la Etapa 1.
#   7. Mantener el bloque de arranque `if __name__ == "__main__":` al final
#      para facilitar la incorporacion progresiva de las siguientes etapas.
# ==============================================================================

PROYECTO_NOMBRE: str = "C-Pro-Fractal"
PROYECTO_CODIGO_INTERNO: str = "CPF-CORE"
PROYECTO_VERSION: str = "0.1.0-etapa1"
ARQUITECTURA_NOMBRE: str = "RACM - Enrutamiento Adaptativo y Memoria Fractal"
ETAPA_ACTUAL: int = 1
TOTAL_ETAPAS_PLAN: int = 140
BLOQUES_PLAN: int = 20
ETAPAS_POR_BLOQUE: int = 7

BASE_DIR: Path = Path(__file__).resolve().parent
DATA_DIR: Path = BASE_DIR / "data"
LOGS_DIR: Path = BASE_DIR / "logs"
BACKUPS_DIR: Path = BASE_DIR / "backups"
CACHE_DIR: Path = BASE_DIR / "cache"
SCHEMAS_DIR: Path = BASE_DIR / "schemas"
TEMP_DIR: Path = BASE_DIR / "tmp"

MANIFEST_FILE: Path = DATA_DIR / "etapa_1_manifest.json"
SNAPSHOT_FILE: Path = DATA_DIR / "etapa_1_estado.json"
HEALTH_REPORT_FILE: Path = DATA_DIR / "etapa_1_salud.json"
BOOT_LOG_FILE: Path = LOGS_DIR / "etapa_1_arranque.log"
AUDIT_LOG_FILE: Path = LOGS_DIR / "etapa_1_auditoria.log"

MAX_LOG_BYTES: int = 512 * 1024
MAX_LOG_ARCHIVOS: int = 5
MAX_LINEAS_CONSULTA: int = 500
DEFAULT_LINEAS_CONSULTA: int = 50
DEFAULT_PORT: int = 5000
DEFAULT_HOST: str = "0.0.0.0"

_LOCK_ESTADO = threading.RLock()
_LOCK_LOG = threading.RLock()
_TIEMPO_ARRANQUE_MONO: float = time.monotonic()


@dataclass
class DefinicionDirectorio:
    clave: str
    ruta: Path
    descripcion: str
    critico: bool = True
    limpiar_en_mantenimiento: bool = False


@dataclass
class ResultadoVerificacionDirectorio:
    clave: str
    ruta: str
    descripcion: str
    critico: bool
    existe_previo: bool
    existe_actual: bool
    creado_ahora: bool
    es_directorio: bool
    legible: bool
    escribible: bool
    prueba_escritura_ok: bool
    prueba_lectura_ok: bool
    prueba_borrado_ok: bool
    espacio_libre_bytes: Optional[int]
    espacio_total_bytes: Optional[int]
    error: Optional[str] = None


@dataclass
class EventoRegistro:
    timestamp_utc: str
    nivel: str
    etapa: int
    categoria: str
    mensaje: str
    metadatos: Dict[str, Any] = field(default_factory=dict)

    def a_linea_texto(self) -> str:
        meta_str = ""
        if self.metadatos:
            try:
                meta_str = " | " + json.dumps(
                    self.metadatos, ensure_ascii=False, separators=(",", ":")
                )
            except (TypeError, ValueError):
                meta_str = " | meta_no_serializable"
        return (
            f"[{self.timestamp_utc}] [{self.nivel}] "
            f"[ETAPA:{self.etapa}] [{self.categoria}] {self.mensaje}{meta_str}"
        )


@dataclass
class ResumenEtapa1:
    proyecto: str
    codigo_interno: str
    version: str
    arquitectura: str
    etapa_actual: int
    total_etapas_plan: int
    bloque_actual: int
    posicion_en_bloque: int
    estado_general: str
    generado_utc: str
    uptime_segundos: float
    entorno: Dict[str, Any]
    directorios: List[Dict[str, Any]]
    archivos_sistema: Dict[str, str]
    siguiente_etapa: Dict[str, Any]


CATALOGO_DIRECTORIOS: List[DefinicionDirectorio] = [
    DefinicionDirectorio(
        clave="base",
        ruta=BASE_DIR,
        descripcion="Directorio raiz del proyecto C-Pro-Fractal",
        critico=True,
        limpiar_en_mantenimiento=False,
    ),
    DefinicionDirectorio(
        clave="datos",
        ruta=DATA_DIR,
        descripcion="Almacenamiento de estados, snapshots y bases ligeras",
        critico=True,
        limpiar_en_mantenimiento=False,
    ),
    DefinicionDirectorio(
        clave="registros",
        ruta=LOGS_DIR,
        descripcion="Registros operativos, de arranque y de auditoria",
        critico=True,
        limpiar_en_mantenimiento=False,
    ),
    DefinicionDirectorio(
        clave="respaldos",
        ruta=BACKUPS_DIR,
        descripcion="Copias de seguridad locales de estado y configuracion",
        critico=True,
        limpiar_en_mantenimiento=False,
    ),
    DefinicionDirectorio(
        clave="cache",
        ruta=CACHE_DIR,
        descripcion="Espacio de cache temporal para estructuras y consultas",
        critico=False,
        limpiar_en_mantenimiento=True,
    ),
    DefinicionDirectorio(
        clave="esquemas",
        ruta=SCHEMAS_DIR,
        descripcion="Definiciones de formatos, contratos y plantillas",
        critico=False,
        limpiar_en_mantenimiento=False,
    ),
    DefinicionDirectorio(
        clave="temporal",
        ruta=TEMP_DIR,
        descripcion="Archivos transitorios de verificacion y lotes",
        critico=False,
        limpiar_en_mantenimiento=True,
    ),
]


# ==============================================================================
# UTILIDADES DE TIEMPO, HASH Y ENTORNO
# ==============================================================================

def obtener_timestamp_utc() -> str:
    """Retorna la fecha y hora actual en UTC formato ISO-8601."""
    return datetime.now(timezone.utc).isoformat()


def obtener_uptime_segundos() -> float:
    """Retorna el tiempo transcurrido en segundos desde el inicio del modulo."""
    return round(max(0.0, time.monotonic() - _TIEMPO_ARRANQUE_MONO), 4)


def calcular_sha256_texto(texto: str) -> str:
    """Calcula el hash SHA-256 hexadecimal de una cadena UTF-8."""
    return hashlib.sha256(texto.encode("utf-8")).hexdigest()


def calcular_sha256_archivo(ruta_archivo: Path) -> Optional[str]:
    """Calcula el hash SHA-256 de un archivo si existe y es legible."""
    if not ruta_archivo.exists() or not ruta_archivo.is_file():
        return None
    digest = hashlib.sha256()
    try:
        with ruta_archivo.open("rb") as fh:
            while True:
                bloque = fh.read(65536)
                if not bloque:
                    break
                digest.update(bloque)
        return digest.hexdigest()
    except OSError:
        return None


def parsear_entero_seguro(
    valor: Any,
    defecto: int,
    minimo: Optional[int] = None,
    maximo: Optional[int] = None,
) -> int:
    """Convierte un valor a entero de forma segura aplicando limites opcionales."""
    try:
        numero = int(str(valor).strip())
    except (TypeError, ValueError):
        numero = defecto

    if minimo is not None and numero < minimo:
        numero = minimo
    if maximo is not None and numero > maximo:
        numero = maximo
    return numero


def leer_env_limpio(clave: str, defecto: str = "") -> str:
    """Lee una variable de entorno recortando espacios extremos."""
    raw = os.environ.get(clave)
    if raw is None:
        return defecto
    return raw.strip()


def obtener_hostname_seguro() -> str:
    """Obtiene el nombre del host sin lanzar excepciones."""
    try:
        return socket.gethostname()
    except OSError:
        return "desconocido"


def obtener_espacio_disco(ruta: Path) -> Tuple[Optional[int], Optional[int]]:
    """Obtiene espacio libre y total en bytes para la ruta indicada."""
    objetivo = ruta if ruta.exists() else ruta.parent
    try:
        uso = shutil.disk_usage(objetivo)
        return int(uso.free), int(uso.total)
    except OSError:
        return None, None


def recolectar_info_entorno() -> Dict[str, Any]:
    """Recopila datos utiles del interprete Python, sistema y variables clave."""
    puerto = parsear_entero_seguro(
        leer_env_limpio("PORT", str(DEFAULT_PORT)),
        defecto=DEFAULT_PORT,
        minimo=1,
        maximo=65535,
    )
    entorno_app = leer_env_limpio("CPF_ENV", "desarrollo")
    debug_raw = leer_env_limpio("CPF_DEBUG", "false").lower()
    debug_activo = debug_raw in ("1", "true", "yes", "si", "on")

    return {
        "python_version": sys.version.split()[0],
        "python_version_completa": sys.version.replace("\n", " "),
        "plataforma": sys.platform,
        "sistema_operativo": platform.system(),
        "release_so": platform.release(),
        "arquitectura_maquina": platform.machine(),
        "hostname": obtener_hostname_seguro(),
        "pid": os.getpid(),
        "cwd": os.getcwd(),
        "puerto_configurado": puerto,
        "entorno_app": entorno_app,
        "debug_solicitado": debug_activo,
        "variables_entorno_relevantes": {
            "PORT_definida": "PORT" in os.environ,
            "CPF_ENV_definida": "CPF_ENV" in os.environ,
            "RENDER_definida": "RENDER" in os.environ,
        },
    }


# ==============================================================================
# GESTION DE REGISTROS (LOGS) CON ROTACION SIMPLE
# ==============================================================================

def _rotar_archivo_log_si_aplica(archivo_log: Path) -> None:
    """Rota el archivo de log si supera MAX_LOG_BYTES."""
    if not archivo_log.exists() or not archivo_log.is_file():
        return
    try:
        tamano = archivo_log.stat().st_size
    except OSError:
        return

    if tamano < MAX_LOG_BYTES:
        return

    mas_antiguo = archivo_log.parent / f"{archivo_log.name}.{MAX_LOG_ARCHIVOS}"
    if mas_antiguo.exists():
        try:
            mas_antiguo.unlink()
        except OSError:
            pass

    for indice in range(MAX_LOG_ARCHIVOS - 1, 0, -1):
        origen = archivo_log.parent / f"{archivo_log.name}.{indice}"
        destino = archivo_log.parent / f"{archivo_log.name}.{indice + 1}"
        if origen.exists():
            try:
                origen.replace(destino)
            except OSError:
                pass

    destino_1 = archivo_log.parent / f"{archivo_log.name}.1"
    try:
        archivo_log.replace(destino_1)
    except OSError:
        pass


def escribir_evento_log(
    mensaje: str,
    nivel: str = "INFO",
    categoria: str = "SISTEMA",
    metadatos: Optional[Dict[str, Any]] = None,
    archivo_objetivo: Optional[Path] = None,
) -> EventoRegistro:
    """Registra un evento en el log de arranque o en el archivo indicado."""
    nivel_limpio = (nivel or "INFO").strip().upper()
    if nivel_limpio not in ("DEBUG", "INFO", "WARN", "ERROR", "AUDIT"):
        nivel_limpio = "INFO"

    categoria_limpia = (categoria or "SISTEMA").strip().upper()
    evento = EventoRegistro(
        timestamp_utc=obtener_timestamp_utc(),
        nivel=nivel_limpio,
        etapa=ETAPA_ACTUAL,
        categoria=categoria_limpia,
        mensaje=str(mensaje),
        metadatos=metadatos or {},
    )

    destino = archivo_objetivo or BOOT_LOG_FILE
    linea = evento.a_linea_texto() + "\n"

    with _LOCK_LOG:
        try:
            destino.parent.mkdir(parents=True, exist_ok=True)
            _rotar_archivo_log_si_aplica(destino)
            with destino.open("a", encoding="utf-8") as fh:
                fh.write(linea)
        except OSError:
            pass

    return evento


def escribir_auditoria(
    accion: str,
    detalle: str,
    metadatos: Optional[Dict[str, Any]] = None,
) -> EventoRegistro:
    """Registra una accion relevante en el log de auditoria de la Etapa 1."""
    return escribir_evento_log(
        mensaje=f"[{accion}] {detalle}",
        nivel="AUDIT",
        categoria="AUDITORIA",
        metadatos=metadatos,
        archivo_objetivo=AUDIT_LOG_FILE,
    )


def leer_lineas_log(
    archivo_log: Optional[Path] = None,
    limite: int = DEFAULT_LINEAS_CONSULTA,
    nivel_filtro: Optional[str] = None,
) -> Dict[str, Any]:
    """Lee lineas de un archivo de log con limite y filtro opcional por nivel."""
    objetivo = archivo_log or BOOT_LOG_FILE
    limite_seguro = parsear_entero_seguro(
        limite,
        defecto=DEFAULT_LINEAS_CONSULTA,
        minimo=1,
        maximo=MAX_LINEAS_CONSULTA,
    )
    nivel_norm = nivel_filtro.strip().upper() if nivel_filtro else None

    if not objetivo.exists() or not objetivo.is_file():
        return {
            "archivo": str(objetivo),
            "existe": False,
            "total_lineas_archivo": 0,
            "lineas_devueltas": 0,
            "lineas": [],
        }

    try:
        todas = objetivo.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError as exc:
        return {
            "archivo": str(objetivo),
            "existe": True,
            "error": str(exc),
            "total_lineas_archivo": 0,
            "lineas_devueltas": 0,
            "lineas": [],
        }

    if nivel_norm:
        marcador = f"[{nivel_norm}]"
        filtradas = [linea for linea in todas if marcador in linea]
    else:
        filtradas = todas

    recorte = filtradas[-limite_seguro:]
    return {
        "archivo": str(objetivo),
        "existe": True,
        "tamano_bytes": objetivo.stat().st_size,
        "sha256": calcular_sha256_archivo(objetivo),
        "total_lineas_archivo": len(todas),
        "total_coincidentes": len(filtradas),
        "lineas_devueltas": len(recorte),
        "lineas": recorte,
    }


# ==============================================================================
# VERIFICACION Y PREPARACION DE ESTRUCTURA DE CARPETAS
# ==============================================================================

def _probar_ciclo_archivo_temporal(directorio: Path) -> Tuple[bool, bool, bool, Optional[str]]:
    """Valida escritura, lectura y eliminacion de un archivo de prueba."""
    archivo_prueba = directorio / f".cpf_etapa1_probe_{os.getpid()}.tmp"
    contenido_esperado = f"CPF-ETAPA1-{obtener_timestamp_utc()}"
    escritura_ok = False
    lectura_ok = False
    borrado_ok = False

    try:
        archivo_prueba.write_text(contenido_esperado, encoding="utf-8")
        escritura_ok = archivo_prueba.exists() and archivo_prueba.is_file()
    except OSError as exc:
        return False, False, False, f"Fallo de escritura: {exc}"

    try:
        leido = archivo_prueba.read_text(encoding="utf-8")
        lectura_ok = leido == contenido_esperado
    except OSError as exc:
        return escritura_ok, False, False, f"Fallo de lectura: {exc}"

    try:
        if archivo_prueba.exists():
            archivo_prueba.unlink()
        borrado_ok = not archivo_prueba.exists()
    except OSError as exc:
        return escritura_ok, lectura_ok, False, f"Fallo de borrado: {exc}"

    return escritura_ok, lectura_ok, borrado_ok, None


def verificar_directorio_definido(def_dir: DefinicionDirectorio) -> ResultadoVerificacionDirectorio:
    """Crea el directorio si falta y ejecuta pruebas completas de estado y acceso."""
    ruta = def_dir.ruta
    existe_previo = ruta.exists()
    creado_ahora = False
    error_msg: Optional[str] = None

    if not existe_previo:
        try:
            ruta.mkdir(parents=True, exist_ok=True)
            creado_ahora = True
        except OSError as exc:
            error_msg = f"No se pudo crear el directorio: {exc}"

    existe_actual = ruta.exists()
    es_directorio = ruta.is_dir() if existe_actual else False
    legible = os.access(ruta, os.R_OK) if existe_actual else False
    escribible = os.access(ruta, os.W_OK) if existe_actual else False

    escritura_ok = False
    lectura_ok = False
    borrado_ok = False

    if es_directorio and escribible and legible:
        escritura_ok, lectura_ok, borrado_ok, error_probe = _probar_ciclo_archivo_temporal(ruta)
        if error_probe and not error_msg:
            error_msg = error_probe
    elif existe_actual and not escribible and not error_msg:
        error_msg = "Directorio sin permiso de escritura"

    libre, total = obtener_espacio_disco(ruta)

    return ResultadoVerificacionDirectorio(
        clave=def_dir.clave,
        ruta=str(ruta),
        descripcion=def_dir.descripcion,
        critico=def_dir.critico,
        existe_previo=existe_previo,
        existe_actual=existe_actual,
        creado_ahora=creado_ahora,
        es_directorio=es_directorio,
        legible=legible,
        escribible=escribible,
        prueba_escritura_ok=escritura_ok,
        prueba_lectura_ok=lectura_ok,
        prueba_borrado_ok=borrado_ok,
        espacio_libre_bytes=libre,
        espacio_total_bytes=total,
        error=error_msg,
    )


def evaluar_estado_general(resultados: List[ResultadoVerificacionDirectorio]) -> str:
    """Determina si la estructura esta lista, degradada o con fallos criticos."""
    for res in resultados:
        operativo = (
            res.existe_actual
            and res.es_directorio
            and res.legible
            and res.escribible
            and res.prueba_escritura_ok
            and res.prueba_lectura_ok
            and res.prueba_borrado_ok
        )
        if not operativo and res.critico:
            return "error_critico"

    for res in resultados:
        operativo = (
            res.existe_actual
            and res.es_directorio
            and res.legible
            and res.escribible
            and res.prueba_escritura_ok
            and res.prueba_lectura_ok
            and res.prueba_borrado_ok
        )
        if not operativo and not res.critico:
            return "degradado"

    return "listo"


def construir_manifiesto_estructura() -> Dict[str, Any]:
    """Genera un manifiesto descriptivo de la estructura de carpetas del proyecto."""
    elementos = []
    for item in CATALOGO_DIRECTORIOS:
        elementos.append(
            {
                "clave": item.clave,
                "ruta": str(item.ruta),
                "relativa_a_base": (
                    str(item.ruta.relative_to(BASE_DIR))
                    if item.ruta != BASE_DIR
                    else "."
                ),
                "descripcion": item.descripcion,
                "critico": item.critico,
                "limpiar_en_mantenimiento": item.limpiar_en_mantenimiento,
            }
        )
    return {
        "proyecto": PROYECTO_NOMBRE,
        "etapa": ETAPA_ACTUAL,
        "base_dir": str(BASE_DIR),
        "total_directorios": len(elementos),
        "directorios": elementos,
    }


def guardar_json_atomico(archivo_destino: Path, payload: Dict[str, Any]) -> Dict[str, Any]:
    """Escribe un JSON en disco usando archivo temporal y reemplazo seguro."""
    archivo_destino.parent.mkdir(parents=True, exist_ok=True)
    temporal = archivo_destino.parent / f".{archivo_destino.name}.{os.getpid()}.tmp"
    contenido = json.dumps(payload, indent=2, ensure_ascii=False) + "\n"

    with _LOCK_ESTADO:
        temporal.write_text(contenido, encoding="utf-8")
        temporal.replace(archivo_destino)

    return {
        "archivo": str(archivo_destino),
        "bytes": archivo_destino.stat().st_size,
        "sha256": calcular_sha256_archivo(archivo_destino),
        "guardado_utc": obtener_timestamp_utc(),
    }


def construir_resumen_etapa_1(
    resultados_dirs: Optional[List[ResultadoVerificacionDirectorio]] = None,
) -> ResumenEtapa1:
    """Construye la estructura completa de diagnostico de la Etapa 1."""
    lista_resultados = (
        resultados_dirs
        if resultados_dirs is not None
        else [verificar_directorio_definido(defn) for defn in CATALOGO_DIRECTORIOS]
    )
    estado_general = evaluar_estado_general(lista_resultados)
    bloque_actual = ((ETAPA_ACTUAL - 1) // ETAPAS_POR_BLOQUE) + 1
    posicion_en_bloque = ((ETAPA_ACTUAL - 1) % ETAPAS_POR_BLOQUE) + 1

    return ResumenEtapa1(
        proyecto=PROYECTO_NOMBRE,
        codigo_interno=PROYECTO_CODIGO_INTERNO,
        version=PROYECTO_VERSION,
        arquitectura=ARQUITECTURA_NOMBRE,
        etapa_actual=ETAPA_ACTUAL,
        total_etapas_plan=TOTAL_ETAPAS_PLAN,
        bloque_actual=bloque_actual,
        posicion_en_bloque=posicion_en_bloque,
        estado_general=estado_general,
        generado_utc=obtener_timestamp_utc(),
        uptime_segundos=obtener_uptime_segundos(),
        entorno=recolectar_info_entorno(),
        directorios=[asdict(r) for r in lista_resultados],
        archivos_sistema={
            "manifiesto_json": str(MANIFEST_FILE),
            "snapshot_json": str(SNAPSHOT_FILE),
            "reporte_salud_json": str(HEALTH_REPORT_FILE),
            "log_arranque": str(BOOT_LOG_FILE),
            "log_auditoria": str(AUDIT_LOG_FILE),
        },
        siguiente_etapa={
            "etapa": ETAPA_ACTUAL + 1,
            "objetivo": "Base de datos ligera, identificadores y normalizacion inicial",
            "estado_preparacion": "pendiente_de_orden",
        },
    )


def limpiar_directorios_temporales() -> Dict[str, Any]:
    """Limpia archivos internos dentro de carpetas marcadas como temporales/cache."""
    eliminados: List[str] = []
    errores: List[Dict[str, str]] = []

    for defn in CATALOGO_DIRECTORIOS:
        if not defn.limpiar_en_mantenimiento or not defn.ruta.exists():
            continue
        try:
            for entrada in defn.ruta.iterdir():
                try:
                    if entrada.is_dir():
                        shutil.rmtree(entrada)
                    else:
                        entrada.unlink()
                    eliminados.append(str(entrada))
                except OSError as exc:
                    errores.append({"ruta": str(entrada), "error": str(exc)})
        except OSError as exc:
            errores.append({"ruta": str(defn.ruta), "error": str(exc)})

    escribir_auditoria(
        accion="LIMPIEZA_TEMPORALES",
        detalle=f"Elementos eliminados: {len(eliminados)}, errores: {len(errores)}",
        metadatos={"eliminados_count": len(eliminados), "errores_count": len(errores)},
    )

    return {
        "limpiado_utc": obtener_timestamp_utc(),
        "elementos_eliminados": eliminados,
        "total_eliminados": len(eliminados),
        "errores": errores,
    }


def crear_respaldo_snapshot_etapa_1() -> Dict[str, Any]:
    """Guarda una copia fechada del snapshot actual de la Etapa 1 en backups/."""
    BACKUPS_DIR.mkdir(parents=True, exist_ok=True)
    sello = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    archivo_backup = BACKUPS_DIR / f"etapa_1_snapshot_{sello}.json"

    resumen = construir_resumen_etapa_1()
    datos_backup = {
        "respaldo_creado_utc": obtener_timestamp_utc(),
        "etapa": ETAPA_ACTUAL,
        "resumen": asdict(resumen),
    }
    meta = guardar_json_atomico(archivo_backup, datos_backup)
    escribir_auditoria(
        accion="RESPALDO_SNAPSHOT",
        detalle=f"Respaldo generado en {archivo_backup.name}",
        metadatos=meta,
    )
    return meta


def inicializar_etapa_1() -> Dict[str, Any]:
    """Ejecuta la inicializacion completa de la Etapa 1 y persiste artefactos."""
    resultados_dirs = [verificar_directorio_definido(defn) for defn in CATALOGO_DIRECTORIOS]
    resumen = construir_resumen_etapa_1(resultados_dirs)
    resumen_dict = asdict(resumen)

    manifiesto = construir_manifiesto_estructura()
    info_manifiesto = guardar_json_atomico(MANIFEST_FILE, manifiesto)
    info_snapshot = guardar_json_atomico(SNAPSHOT_FILE, resumen_dict)
    info_salud = guardar_json_atomico(
        HEALTH_REPORT_FILE,
        {
            "etapa": ETAPA_ACTUAL,
            "estado_general": resumen.estado_general,
            "generado_utc": resumen.generado_utc,
            "entorno": resumen.entorno,
            "directorios_ok": sum(
                1
                for r in resultados_dirs
                if r.existe_actual and r.escribible and r.prueba_escritura_ok
            ),
            "directorios_total": len(resultados_dirs),
        },
    )

    escribir_evento_log(
        mensaje=(
            f"Etapa {ETAPA_ACTUAL} inicializada con estado '{resumen.estado_general}' "
            f"({len(resultados_dirs)} directorios revisados)."
        ),
        nivel="INFO" if resumen.estado_general == "listo" else "WARN",
        categoria="INICIALIZACION",
        metadatos={
            "estado_general": resumen.estado_general,
            "snapshot_sha256": info_snapshot.get("sha256"),
        },
    )

    return {
        "resumen": resumen_dict,
        "artefactos": {
            "manifiesto": info_manifiesto,
            "snapshot": info_snapshot,
            "salud": info_salud,
        },
    }


ESTADO_ETAPA_1: Dict[str, Any] = inicializar_etapa_1()


# ==============================================================================
# APLICACION FLASK Y RUTAS DE DIAGNOSTICO DE LA ETAPA 1
# ==============================================================================

app = Flask(__name__)
app.config["JSON_SORT_KEYS"] = False


def _responder_json(payload: Dict[str, Any], codigo_http: int = 200):
    """Helper uniforme para respuestas JSON de la Etapa 1."""
    respuesta = jsonify(payload)
    respuesta.status_code = codigo_http
    return respuesta


@app.before_request
def _antes_de_peticion():
    """Registra trazas ligeras de peticion cuando se solicita en cabecera o query."""
    if request.args.get("traza") == "1":
        escribir_evento_log(
            mensaje=f"Peticion {request.method} en {request.path}",
            nivel="DEBUG",
            categoria="HTTP",
            metadatos={"remote_addr": request.remote_addr or "local"},
        )


@app.errorhandler(404)
def _error_404(error):
    return _responder_json(
        {
            "estado": "error",
            "codigo": 404,
            "etapa": ETAPA_ACTUAL,
            "mensaje": "Ruta no encontrada en la Etapa 1.",
            "ruta_solicitada": request.path,
            "rutas_disponibles": [
                "/",
                "/salud",
                "/etapa-1",
                "/etapa-1/manifiesto",
                "/etapa-1/verificar",
                "/etapa-1/respaldar",
                "/etapa-1/limpiar-tmp",
                "/etapa-1/logs",
            ],
        },
        codigo_http=404,
    )


@app.errorhandler(405)
def _error_405(error):
    return _responder_json(
        {
            "estado": "error",
            "codigo": 405,
            "etapa": ETAPA_ACTUAL,
            "mensaje": "Metodo HTTP no permitido para esta ruta.",
            "ruta_solicitada": request.path,
            "metodo": request.method,
        },
        codigo_http=405,
    )


@app.errorhandler(Exception)
def _error_interno(error: Exception):
    escribir_evento_log(
        mensaje=f"Error no controlado en ruta {request.path}: {error}",
        nivel="ERROR",
        categoria="EXCEPCION",
    )
    return _responder_json(
        {
            "estado": "error",
            "codigo": 500,
            "etapa": ETAPA_ACTUAL,
            "mensaje": "Error interno en la Etapa 1.",
            "detalle": str(error),
        },
        codigo_http=500,
    )


@app.route("/", methods=["GET"])
def ruta_raiz():
    """Punto de entrada principal de la Etapa 1."""
    resumen = ESTADO_ETAPA_1.get("resumen", {})
    return _responder_json(
        {
            "estado": "ok",
            "proyecto": PROYECTO_NOMBRE,
            "codigo_interno": PROYECTO_CODIGO_INTERNO,
            "version": PROYECTO_VERSION,
            "arquitectura": ARQUITECTURA_NOMBRE,
            "etapa_activa": ETAPA_ACTUAL,
            "estado_estructura": resumen.get("estado_general", "desconocido"),
            "uptime_segundos": obtener_uptime_segundos(),
            "rutas_disponibles": [
                "/",
                "/salud",
                "/etapa-1",
                "/etapa-1/manifiesto",
                "/etapa-1/verificar",
                "/etapa-1/respaldar",
                "/etapa-1/limpiar-tmp",
                "/etapa-1/logs",
            ],
        }
    )


@app.route("/salud", methods=["GET"])
def ruta_salud():
    """Chequeo rapido de salud para plataformas y pruebas."""
    resumen_actual = construir_resumen_etapa_1()
    codigo_http = 200 if resumen_actual.estado_general != "error_critico" else 503
    return _responder_json(
        {
            "estado": "ok" if codigo_http == 200 else "error",
            "estado_estructura": resumen_actual.estado_general,
            "etapa": ETAPA_ACTUAL,
            "timestamp_utc": obtener_timestamp_utc(),
            "uptime_segundos": resumen_actual.uptime_segundos,
        },
        codigo_http=codigo_http,
    )


@app.route("/etapa-1", methods=["GET"])
def ruta_etapa_1():
    """Retorna el estado y diagnostico detallado de la Etapa 1."""
    resumen_actual = construir_resumen_etapa_1()
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_ACTUAL,
            "resumen": asdict(resumen_actual),
            "artefactos_iniciales": ESTADO_ETAPA_1.get("artefactos", {}),
        }
    )


@app.route("/etapa-1/manifiesto", methods=["GET"])
def ruta_manifiesto_etapa_1():
    """Devuelve el manifiesto de directorios configurados para C-Pro-Fractal."""
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_ACTUAL,
            "manifiesto": construir_manifiesto_estructura(),
        }
    )


@app.route("/etapa-1/verificar", methods=["GET", "POST"])
def ruta_verificar_etapa_1():
    """Revalida carpetas y permisos, actualiza el snapshot y registra auditoria."""
    nota = ""
    if request.method == "POST":
        cuerpo = request.get_json(silent=True)
        if isinstance(cuerpo, dict):
            nota = str(cuerpo.get("nota", "")).strip()
    elif request.args.get("nota"):
        nota = str(request.args.get("nota", "")).strip()

    resultados = [verificar_directorio_definido(defn) for defn in CATALOGO_DIRECTORIOS]
    resumen = construir_resumen_etapa_1(resultados)
    resumen_dict = asdict(resumen)
    info_snapshot = guardar_json_atomico(SNAPSHOT_FILE, resumen_dict)

    with _LOCK_ESTADO:
        ESTADO_ETAPA_1["resumen"] = resumen_dict
        ESTADO_ETAPA_1["artefactos"]["snapshot"] = info_snapshot

    escribir_auditoria(
        accion="VERIFICACION_ESTRUCTURA",
        detalle=f"Estado resultante: {resumen.estado_general}",
        metadatos={"nota": nota or None, "snapshot_sha256": info_snapshot.get("sha256")},
    )

    codigo_http = 200 if resumen.estado_general != "error_critico" else 503
    return _responder_json(
        {
            "estado": "ok" if codigo_http == 200 else "error",
            "etapa": ETAPA_ACTUAL,
            "verificado_utc": obtener_timestamp_utc(),
            "nota": nota or None,
            "snapshot": info_snapshot,
            "resumen": resumen_dict,
        },
        codigo_http=codigo_http,
    )


@app.route("/etapa-1/respaldar", methods=["POST", "GET"])
def ruta_respaldar_etapa_1():
    """Crea un respaldo del snapshot de la Etapa 1 en la carpeta backups/."""
    meta = crear_respaldo_snapshot_etapa_1()
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_ACTUAL,
            "mensaje": "Respaldo de Etapa 1 generado correctamente.",
            "respaldo": meta,
        }
    )


@app.route("/etapa-1/limpiar-tmp", methods=["POST", "GET"])
def ruta_limpiar_tmp_etapa_1():
    """Limpia carpetas temporales y de cache no criticas."""
    resultado = limpiar_directorios_temporales()
    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_ACTUAL,
            "resultado": resultado,
        }
    )


@app.route("/etapa-1/logs", methods=["GET"])
def ruta_logs_etapa_1():
    """Consulta lineas de los archivos de log de la Etapa 1."""
    tipo = request.args.get("tipo", "arranque").strip().lower()
    limite = request.args.get("lineas", str(DEFAULT_LINEAS_CONSULTA))
    nivel = request.args.get("nivel")

    archivo = AUDIT_LOG_FILE if tipo in ("auditoria", "audit") else BOOT_LOG_FILE
    lectura = leer_lineas_log(archivo_log=archivo, limite=limite, nivel_filtro=nivel)

    return _responder_json(
        {
            "estado": "ok",
            "etapa": ETAPA_ACTUAL,
            "tipo_log": "auditoria" if archivo == AUDIT_LOG_FILE else "arranque",
            "consulta": lectura,
        }
    )


if __name__ == "__main__":
    puerto_arranque = parsear_entero_seguro(
        leer_env_limpio("PORT", str(DEFAULT_PORT)),
        defecto=DEFAULT_PORT,
        minimo=1,
        maximo=65535,
    )
    host_arranque = leer_env_limpio("HOST", DEFAULT_HOST) or DEFAULT_HOST
    debug_arranque = leer_env_limpio("CPF_DEBUG", "false").lower() in (
        "1",
        "true",
        "yes",
        "si",
        "on",
    )

    escribir_evento_log(
        mensaje=f"Iniciando servidor {PROYECTO_NOMBRE} en {host_arranque}:{puerto_arranque}",
        nivel="INFO",
        categoria="SERVIDOR",
        metadatos={"debug": debug_arranque, "etapa": ETAPA_ACTUAL},
    )
    app.run(host=host_arranque, port=puerto_arranque, debug=debug_arranque)
