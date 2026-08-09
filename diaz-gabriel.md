# Investigación individual — NañoClean

**Nombre completo:** Gabriel Alexander Díaz Jiménez 
**Proyecto:** NañoClean
**Docente:** Ing. Richard Armijos Merino

---

## 1. Concurrencia con uasyncio

En ñañoclean, el ESP32 publica hacia **HiveMQ Cloud** por MQTT sobre TLS (puerto 8883), y la vista `/nodos` consume un topic de heartbeat (`v1/residuos/sensor/heartbeat`) para saber si cada nodo sigue en línea. Un firmware típico para ese comportamiento, con `time.sleep()` bloqueante, se vería así:

```python
# Versión con time.sleep() (bloqueante)
while True:
    distancia = medir_hcsr04()
    nivel = calcular_porcentaje(distancia)
    cliente_mqtt.publish("v1/residuos/sensor/heartbeat", json_heartbeat(nivel))
    time.sleep(2)  # bloquea todo el programa por 2 segundos
```

El problema de `time.sleep(2)` es que congela por completo el intérprete de MicroPython durante esos dos segundos: ninguna otra tarea (ni siquiera comprobar si llegó un mensaje MQTT entrante, como un comando de reseteo) puede ejecutarse mientras tanto. Con `uasyncio` esto se resuelve reemplazando el bucle por corrutinas que ceden el control con `await asyncio.sleep()` en lugar de bloquear el hilo:

```python
import uasyncio as asyncio

async def tarea_heartbeat():
    while True:
        distancia = medir_hcsr04()
        nivel = calcular_porcentaje(distancia)
        cliente_mqtt.publish("v1/residuos/sensor/heartbeat", json_heartbeat(nivel))
        await asyncio.sleep(2)  # cede el control, no bloquea

async def tarea_comando_remoto():
    while True:
        msg = cliente_mqtt.check_msg()
        if msg == b"reset":
            reiniciar_conteo()
        await asyncio.sleep_ms(200)

async def main():
    asyncio.create_task(tarea_heartbeat())
    asyncio.create_task(tarea_comando_remoto())
    while True:
        await asyncio.sleep(1)

asyncio.run(main())
```

La diferencia clave está en `await asyncio.sleep_ms(period_ms)` dentro de la función `blink`, exactamente el mismo patrón que usa el ejemplo oficial de MicroPython para correr dos parpadeos de LED en paralelo sin que uno bloquee al otro. Con esta reescritura, la tarea nueva que podría correr en paralelo es justamente la que menciona la guía: **escuchar un comando remoto por MQTT para resetear el conteo del sensor**, sin tener que esperar a que termine el ciclo de heartbeat actual. Esto importa especialmente para NañoClean porque la vista `/nodos` marca un contenedor como offline si no recibe heartbeat en más de 10 minutos: si el ESP32 queda bloqueado en un `time.sleep()` largo por cualquier motivo, ese heartbeat se retrasa y el dashboard podría marcar el nodo como caído aunque el hardware siga físicamente encendido. Con `uasyncio`, el heartbeat y la escucha de comandos corren en el mismo *event loop* sin bloquearse entre sí, así que un comando remoto de reseteo se procesa casi de inmediato en vez de esperar al próximo ciclo de 2 segundos.

**Fuente primaria:** MicroPython, *asyncio — asynchronous I/O scheduler*, documentación oficial. https://docs.micropython.org/en/latest/library/asyncio.html

---

## 2. Resiliencia de nodo

Actualmente, si el ESP32 pierde la conexión WiFi justo mientras espera el resultado de una clasificación proveniente de la laptop con webcam que corre YOLOv8, ese dato de clasificación se pierde: no hay una cola local ni un mecanismo de reintento que lo retenga hasta que la conexión se restablezca, y el bucle principal puede quedar esperando indefinidamente una respuesta que nunca llegará por ese canal caído. Además, como el broker es HiveMQ Cloud sobre TLS (puerto 8883) y no un broker local, cada reconexión también implica volver a completar el *handshake* TLS, lo que hace más costoso un ciclo de reintentos mal manejado. Si además no existe un Watchdog Timer activo, el nodo puede quedar "colgado" en ese estado sin que nadie lo note hasta revisar físicamente el dispositivo — o hasta que la vista `/nodos` del dashboard lo marque en rojo como offline tras 10 minutos sin heartbeat.

La solución consta de dos partes. Primero, un **Watchdog Timer (WDT)**, que reinicia el sistema si la aplicación entra en un estado no recuperable y deja de "alimentarlo" periódicamente:

```python
from machine import WDT

wdt = WDT(timeout=5000)  # 5 segundos, mínimo permitido en ESP32

while True:
    # ... lógica de medición y publicación ...
    wdt.feed()  # si esto no se ejecuta a tiempo, el WDT reinicia el ESP32
```

Segundo, una **reconexión WiFi con backoff** alrededor del bloque que espera la clasificación, para no perder el ciclo por completo:

```python
import network
import time

def reconectar_wifi(wlan, intentos_max=5):
    espera = 1
    for intento in range(intentos_max):
        if wlan.isconnected():
            return True
        wlan.connect(SSID, PASSWORD)
        time.sleep(espera)
        espera = min(espera * 2, 30)  # backoff exponencial, tope de 30s
    return wlan.isconnected()
```

Según la documentación oficial de MicroPython, el WDT existe justamente para reiniciar el sistema cuando la aplicación se cuelga o entra en un estado del que no puede recuperarse por sí sola, y una vez iniciado no puede detenerse ni reconfigurarse — por lo que su timeout (aquí, 5000 ms) debe elegirse con cuidado para que sea mayor al tiempo normal de un ciclo de medición, pero lo bastante corto para detectar un cuelgue real. Sin este mecanismo combinado (WDT + reconexión), un ESP32 que pierde WiFi mientras espera una clasificación puede quedar indefinidamente bloqueado sin publicar más datos. En términos del dashboard real de NañoClean, eso se traduce directamente en la vista `/nodos`: el badge cambiaría de ONLINE a OFFLINE y la card se pintaría de fondo rojo suave tras 10 minutos sin heartbeat — pero nadie lo notaría en el momento exacto en que ocurre, solo cuando alguien revise esa vista o cuando ya haya pasado el umbral de 10 minutos.

**Fuente primaria:** MicroPython, *class WDT — watchdog timer*, documentación oficial. https://docs.micropython.org/en/latest/library/machine.WDT.html

---

## 3. Observabilidad

Si el pipeline completo (ESP32 → laptop con webcam corriendo YOLOv8 → dashboard) dejara de mostrar clasificaciones nuevas, investigaría primero el eslabón más cercano al origen del dato: **el ESP32**, porque es el punto donde más variables físicas entran en juego (alimentación, WiFi, sensor) y porque si falla ahí, ningún dato llega siquiera a generarse para los otros dos componentes. Solo después de confirmar que el ESP32 sigue publicando por MQTT tendría sentido revisar si la laptop está recibiendo la señal de la webcam y procesándola con YOLOv8, y por último si el dashboard está leyendo correctamente los resultados ya procesados vía WebSocket.

Para descartar cada punto con un sistema de trazas tipo OpenTelemetry, la pregunta que le haría a cada eslabón sería distinta:

- **ESP32:** ¿existe un *span* que registre el intento de publicación MQTT y su timestamp? Si el último span visible es antiguo, el problema está en el nodo o en su conexión, no más adelante en la cadena.
- **Laptop / YOLOv8:** ¿el span de procesamiento del modelo se creó como hijo (*child span*) del span de captura de la webcam? Si la cámara capturó el residuo pero no hay span de inferencia, el problema está en el procesamiento del modelo, no en la captura.
- **Dashboard:** ¿hay un span que registre la lectura del resultado final? Si existe el span de inferencia pero no el de lectura del dashboard, el corte está en esa última conexión.

Esto funciona porque, según la documentación oficial, un *Trace* representa el recorrido completo de una operación a través de un sistema distribuido, compuesto por uno o más *Spans*, y la relación padre-hijo entre esos spans permite reconstruir en qué punto exacto de la cadena se cortó el flujo — en lugar de revisar manualmente log por log en cada componente por separado. Como los tres eslabones de NañoClean corren en dispositivos y procesos distintos (ESP32, laptop con la webcam y YOLOv8, servidor del dashboard), sin este contexto de trazas propagado entre ellos sería muy difícil saber, solo con "dejó de haber datos nuevos", si el corte fue en la medición, en la clasificación o en la visualización.

**Fuente primaria:** OpenTelemetry, *Traces*, documentación oficial de conceptos. https://opentelemetry.io/docs/concepts/signals/traces/

---

## Nota de autor (uso de IA)

Usé un asistente de IA para investigar y organizar esta actividad. No tenía acceso directo al firmware del ESP32 en el repositorio, así que el asistente simuló el código de los Temas 1 y 2 a partir del contexto real de la aplicación web que sí pude compartirle (broker HiveMQ Cloud sobre TLS, topic `v1/residuos/sensor/heartbeat`, y el comportamiento de la vista `/nodos` marcando offline tras 10 minutos sin heartbeat). Esto significa que el código de esas dos secciones **no está verificado contra el firmware real** y debo confirmarlo o corregirlo contra el repositorio antes de que cuente como análisis definitivo de mi propio código. Sí verifiqué contra la documentación oficial de MicroPython que la sintaxis de `uasyncio.create_task()` y `await asyncio.sleep()` fuera correcta, comparándola con el ejemplo oficial de parpadeo de LEDs, que usa ese mismo patrón para correr dos tareas en paralelo sin bloquearse. También confirmé en la documentación de `machine.WDT` que el timeout mínimo en ESP32 es de un segundo y que, una vez iniciado, el watchdog no puede detenerse ni reconfigurarse. En observabilidad, contrasté la relación padre-hijo entre spans con la documentación de conceptos de OpenTelemetry para asegurar que el orden de investigación propuesto (ESP32 → laptop con YOLOv8 → dashboard) fuera consistente con cómo se propaga el contexto de trazas entre servicios distintos.
