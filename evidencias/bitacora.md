# Bitácora de desarrollo — Laboratorio 2.2

- Estudiante: Jefferson Mejia
- NRC: 32808
- Fecha de inicio: 2026-12-07

> Formato por paso: hora | qué se hizo | esperado | ocurrido | corrección.
> Desarrollo asistido por IA (Claude Code); ver el registro de uso de IA en el README.
> Las predicciones previas no se registraron antes de cada ejecución; se indica en cada fase.

## Fase 1. Preparación del proyecto

- **17:32–17:38** | Proyecto Maven `ec.edu.espe.pa:lab22-reactor-mejia`, pom.xml de la guía (reactor-bom 2025.0.9, junit-jupiter 5.11.4, surefire 3.5.2, exec 3.5.0) y `ReactorDisponibleTest`.
- **Esperado:** Java 21 en `mvn -v`; reactor-core y reactor-test en el árbol; 1 prueba aprobada.
- **Ocurrido:** Apache Maven 3.9.16, Java 21.0.11 (Oracle); `reactor-core:jar:3.8.9:compile`, `reactor-test:jar:3.8.9:test`; `Tests run: 1, Failures: 0, Errors: 0`, BUILD SUCCESS. Primera ejecución 57 s (descarga de dependencias).
- **Corrección:** ninguna.

## Fase 2. Demostración: Mono, Flux, suscripción y señales

- **17:43** | `Demostracion` creada tal como la entrega la guía.
- **Esperado (según la guía):** "Mono definido" antes de "onSubscribe"; main libre; onNext 10 y 20; onError "falla en 3" sin onComplete; "Recibido" en un hilo parallel-N tras ~200 ms.
- **Predicción previa:** no se registró una predicción propia antes de ejecutar; la referencia fue el resultado esperado según la guía (línea anterior). El desarrollo se delegó a la IA (ver registro de IA en el README).
- **Ocurrido 1:** `mvn -q compile exec:java -Dexec.mainClass=...Demostracion` ejecutó `App` y falló (`An exception occurred while executing the Java class. ec.edu.espe.pa.reactivo.App`).
  - **Causa:** en el pom, `<configuration><mainClass>` del exec-maven-plugin tiene prioridad sobre la propiedad `-Dexec.mainClass`.
  - **Corrección:** propiedad `<exec.mainClass>` con App por defecto y `<mainClass>${exec.mainClass}</mainClass>`; la línea de comandos ahora la sustituye.
- **Ocurrido 2:** tildes corruptas en la consola (`todav�a`). **Corrección:** `.mvn/jvm.config` con `-Dstdout.encoding=UTF-8` y la consola de PowerShell en UTF-8 (`[Console]::OutputEncoding = [Text.Encoding]::UTF8`).
- **Ocurrido 3 (salida final, en `evidencias/demostracion.txt`):**
  ```
  Mono definido; todavía no hay suscripción
  onSubscribe en ec.edu.espe.pa.reactivo.Demostracion.main()
  main sigue libre mientras corre la demora
  onNext 10
  onNext 20
  onError falla en 3
  Recibido: hola desde parallel-1
  ```
  - El hilo principal aparece como `ec.edu.espe.pa.reactivo.Demostracion.main()` y no como `main`: `exec:java` ejecuta la clase dentro de la JVM de Maven en un hilo con ese nombre. Sigue siendo el hilo que llama a `subscribe`.
- **Por qué "Mono definido" aparece antes que onSubscribe:** definir el Mono solo arma la cadena; `doOnSubscribe` se ejecuta cuando alguien llama a `subscribe()`, y eso ocurre después del `println`.

### Paso 2.2: experimento take (main temporal, ya eliminado)

```
--- a) doOnCancel ANTES de take(1)
A
cancelación observada
--- b) doOnCancel DESPUÉS de take(1)
A
--- c) doOnCancel ANTES de take(3)
A
B
C
cancelación observada con take(3)
--- d) doOnCancel ANTES de take(4)
A
B
C
onComplete
```

- a) sí observa la cancelación; b) no, porque aguas abajo de take(1) solo llega onComplete.
- **Diferencia con la guía:** la guía espera que con take(3) no se cancele nada, pero con Reactor 3.8.9 **sí se cancela**: `take(n)` cancela la fuente en cuanto recibe el n-ésimo elemento, sin esperar a saber si la fuente iba a terminar (no sabe que `just` tiene exactamente 3). Con take(4) el límite no se alcanza: la fuente termina sola con onComplete y no hay cancelación.

## Fase 3. Modelo de dominio y registro de trazas

- **17:47** | `EstadoIncidencia`, `Incidencia` (validación de estado con `Objects.requireNonNull`, `resumen()` = `id + " - " + estado`) y `Traza.registrar` (tiempo con `reloj.now`, hilo actual, `String.formatted` con columnas de ancho fijo, `CopyOnWriteArrayList`).
- **Esperado:** `INC-002 - EN_PROCESO`; id o estado nulo no se construye; dos líneas de traza con las mismas columnas y `t` no decreciente.
- **Predicción previa:** no se registró una predicción propia antes de ejecutar; la referencia fue el resultado esperado según la guía (línea anterior). El desarrollo se delegó a la IA (ver registro de IA en el README).
- **Ocurrido (main temporal del Paso 3.3, ya eliminado):**
  ```
  INC-002 - EN_PROCESO
  estado nulo rechazado: El estado es obligatorio
  id nulo rechazado: El id es obligatorio
  escenario=PRUEBA | evento=SUSCRIPCION         | id=-       | t=   0 ms | hilo=ec.edu.espe.pa.reactivo.Temporal.main()
  escenario=PRUEBA | evento=DATO_EMITIDO        | id=INC-001 | t=   1 ms | hilo=ec.edu.espe.pa.reactivo.Temporal.main() | detalle=INC-001 - ABIERTA
  ```
- **Decisión:** el reloj es el `Scheduler` y no `System.currentTimeMillis()`, para que en las pruebas con tiempo virtual `t` avance con `thenAwait`.
- **Corrección:** ninguna.

## Fase 4. Consulta simulada con Mono y demora no bloqueante

- **17:49** | `ModoSimulacion` y `ServicioIncidencias`: `buscar` devuelve `Mono.error(IllegalStateException)` para INC-002 en modo FALLO, `Mono.just` si existe y `Mono.error(NoSuchElementException)` si no; `consultar` = `Mono.delay(DEMORA).flatMap(tick -> buscar(id)).doOnSubscribe(INICIO_CONSULTA)`.
- **Por qué `buscar(id)` va dentro de `flatMap` y no antes de `Mono.delay`:** si se llamara antes, la búsqueda (y el error) ocurriría al invocar `consultar`, sin suscripción y sin esperar la demora; dentro de `flatMap` se ejecuta solo cuando vence la demora de la suscripción.
- **Esperado:** sin suscribirse no hay líneas; suscrito, INICIO_CONSULTA en el hilo principal y la incidencia ~200 ms después en parallel-N; en modo FALLO, IllegalStateException a los ~200 ms.
- **Predicción previa:** no se registró una predicción propia antes de ejecutar; la referencia fue el resultado esperado según la guía (línea anterior). El desarrollo se delegó a la IA (ver registro de IA en el README).
- **Ocurrido (main temporal, salida completa en `evidencias/main-temporal-fase4.txt`):**
  ```
  1) consultar("INC-001") sin suscribirse -> líneas de traza: 0
  escenario=NORMAL | evento=INICIO_CONSULTA | id=INC-001 | t= 110 ms | hilo=...Temporal.main()
  escenario=NORMAL | evento=MAIN_LIBRE      | id=-       | t= 115 ms | hilo=...Temporal.main()
  escenario=NORMAL | evento=DATO_EMITIDO    | id=INC-001 | t= 328 ms | hilo=parallel-1 | detalle=INC-001 - ABIERTA
  escenario=FALLO_INC_002 | evento=INICIO_CONSULTA | id=INC-002 | t=   0 ms | hilo=...Temporal.main()
  escenario=FALLO_INC_002 | evento=ERROR           | id=INC-002 | t= 221 ms | hilo=parallel-2 | detalle=IllegalStateException: Consulta fallida: INC-002
  ```
- **Observación:** el primer INICIO_CONSULTA salió en t=110 ms porque la primera suscripción carga las clases de Reactor (la traza se creó antes). Entre INICIO y DATO hay 218 ms ≈ DEMORA. En la segunda consulta (clases ya cargadas) empieza en t=0.
- **Corrección:** ninguna.

## Fase 5. Flujo de resúmenes con concatMap, map y trazas

- **17:52** | `resumenes()`: `Flux.fromIterable(IDS).concatMap(servicio::consultar).map(Incidencia::resumen)` y, al final de la cadena (dentro del método, aguas arriba del consumidor), `doOnSubscribe`→SUSCRIPCION, `doOnNext`→DATO_EMITIDO (id + línea), `doOnComplete`→FINALIZACION, `doOnError`→ERROR (tipo y mensaje), `doOnCancel`→CANCELACION. Se devuelve sin suscribirse.
- **Qué observa cada operador:** doOnSubscribe la suscripción (antes de cualquier dato); doOnNext cada línea ya transformada; doOnComplete el fin normal tras INC-003; doOnError la excepción que corta el flujo; doOnCancel la cancelación que sube desde el consumidor.
- **Predicción previa:** no se registró una predicción propia antes de ejecutar; la referencia fue el resultado esperado según la guía (línea anterior). El desarrollo se delegó a la IA (ver registro de IA en el README).
- **Ocurrido — concatMap (main temporal, `evidencias/main-temporal-fase5.txt`):**
  ```
  SUSCRIPCION     t=121  main
  INICIO INC-001  t=127  main
  DATO   INC-001  t=356  parallel-1
  INICIO INC-002  t=358  parallel-1
  DATO   INC-002  t=566  parallel-2
  INICIO INC-003  t=566  parallel-2
  DATO   INC-003  t=769  parallel-3
  FINALIZACION    t=769  parallel-3
  ```
  Cada INICIO_CONSULTA aparece después del DATO_EMITIDO anterior y los datos llegan cada ~200 ms (356 → 566 → 769). Total ≈ 640 ms desde el primer INICIO.
- **Ocurrido — flatMap (mutación temporal):**
  ```
  INICIO INC-001  t=135  main
  INICIO INC-002  t=135  main
  INICIO INC-003  t=148  main
  DATO   INC-001  t=370  parallel-1
  DATO   INC-002  t=370  parallel-1
  DATO   INC-003  t=372  parallel-1
  FINALIZACION    t=372
  ```
  Las tres consultas inician a la vez y terminan juntas en ~230 ms. Aquí salieron en orden por casualidad (todas tienen la misma demora); flatMap no lo garantiza.
- **Incidente:** al restaurar con `git checkout` falló porque `FlujoResumenes.java` aún no estaba versionado; se restauró `concatMap` a mano y se verificó con `Select-String`. Lección: hacer commit antes de mutar.

## Fase 6. Ejecución de los tres escenarios con trazas

- **17:50** | `App`: casos ERROR (FALLO_INC_002) y CANCELACION (NORMAL, `cancel()` en `hookOnNext`); `hookOnComplete`→CONSUMIDOR_COMPLETA, `hookOnError`→CONSUMIDOR_ERROR con el mensaje, `hookOnCancel`→CONSUMIDOR_CANCELA.
- **Esperado — ERROR:** INC-001 recibida; ERROR con "Consulta fallida: INC-002"; CONSUMIDOR_ERROR; **no deben aparecer** INC-003 ni FINALIZACION.
- **Esperado — CANCELACION:** solo INC-001; CANCELACION y CONSUMIDOR_CANCELA; **no deben aparecer** INICIO_CONSULTA de INC-002 ni FINALIZACION; nada durante los 600 ms de observación.
- **Predicción previa:** no se registró una predicción propia antes de ejecutar; la referencia fue el resultado esperado según la guía (línea anterior). El desarrollo se delegó a la IA (ver registro de IA en el README).
- **Ocurrido:** las tres trazas en `evidencias/traza-*.txt` coinciden con lo esperado (las líneas clave están marcadas al final de cada archivo).
  - EXITO: datos a 359 / 574 / 778 ms en parallel-1/2/3; FINALIZACION y CONSUMIDOR_COMPLETA a 778 ms.
  - ERROR: ERROR a 581 ms en parallel-2; sin INC-003.
  - CANCELACION: CANCELACION a 381 ms, CONSUMIDOR_CANCELA a 382 ms; FIN_OBSERVACION a 997 ms sin nada en medio.
- **¿Por qué en la cancelación no aparecen INICIO_CONSULTA de INC-002 ni FINALIZACION?** `cancel()` se llama al recibir INC-001, antes de que concatMap pida el siguiente id; la cancelación sube hasta `Flux.fromIterable`, que ya no entrega INC-002. Cancelar no es finalizar: no se emite onComplete.
- **¿Por qué CANCELACION antes que CONSUMIDOR_CANCELA?** En `BaseSubscriber.cancel()` primero se cancela la suscripción aguas arriba (ahí se ejecuta `doOnCancel`) y después se invoca `hookOnCancel`.
- **Diferencia con la referencia:** la guía muestra `hilo=main`; aquí aparece `hilo=ec.edu.espe.pa.reactivo.App.main()` porque `exec:java` ejecuta App en un hilo de la JVM de Maven con ese nombre. Los primeros eventos empiezan en t≈130 ms por la carga de clases de Reactor tras crear la Traza.
- **Corrección:** ninguna.

## Fase 7. Pruebas automatizadas con StepVerifier y tiempo virtual

- **17:51** | `FlujoResumenesTest` (error y cancelación completados) y `ServicioIncidenciasTest` (fallo de INC-002 y perezosidad). Todas con `withVirtualTime`, flujo construido dentro del proveedor y `verify(TIEMPO_MAXIMO)`.
- **Paso 7.1 — qué comprueba cada `expectNoEvent(199 ms)` de la prueba de éxito:** que en los 199 ms posteriores a la suscripción (o al dato anterior) no llega nada; así se demuestra que cada consulta dura 200 ms y que la siguiente empieza recién al terminar la anterior. Si INC-002 empezara antes de tiempo, su dato llegaría durante ese intervalo y la prueba fallaría con "expected no event".
- **Predicción previa:** no se registró una predicción propia antes de ejecutar; la referencia fue el resultado esperado según la guía (línea anterior). El desarrollo se delegó a la IA (ver registro de IA en el README).
- **Ocurrido:** `Tests run: 7, Failures: 0, Errors: 0, Skipped: 0`, BUILD SUCCESS (`evidencias/mvn-test.txt`). En las pruebas la traza muestra t=0/200/400 ms exactos y `hilo=main`: el reloj virtual ejecuta las tareas en el hilo de la prueba.

### Pasos 7.5 y 7.6: las pruebas fallan cuando deben (`evidencias/mutaciones.txt`)

| Mutación | Pruebas que fallaron | Mensaje |
|---|---|---|
| 7.5a mensaje "Consulta con error" | `errorEnInc002SePropagaYNoSeEmiteInc003`, `enModoDePruebaInc002FallaDespuesDeSuDemora` | `expected: <Consulta fallida: INC-002> but was: <Consulta con error: INC-002>` |
| 7.5b sin `doOnCancel` | `cancelacionTrasLaPrimeraLineaLlegaALaFuente` | `doOnCancel debe registrar CANCELACION` |
| 7.5c DEMORA = 100 ms | `laDemoraIniciaAlSuscribirseYDura200Ms`, `enModoDePruebaInc002FallaDespuesDeSuDemora` | `expected no event: onNext(...)` / `Unexpected error during a no-event expectation` |
| 7.6 concatMap → flatMap | `exitoEmiteLasTresLineasEnOrdenYCompleta`, `cancelacionTrasLaPrimeraLineaLlegaALaFuente`, `errorEnInc002SePropagaYNoSeEmiteInc003` | `Unexpected completion during a no-event expectation`; `No debe iniciarse la consulta de INC-002`; `La traza no debe mencionar INC-003` |

- Tras cada mutación se restauró con `git checkout -- <archivo>` (verificado con `git status`) y al final `mvn test` volvió a 7/7.
- **Observaciones:** en 7.5b la sonda `assertWasCancelled()` **no** falló, porque `PublisherProbe` envuelve el flujo y detecta la cancelación por sí misma; lo que detecta la falta de `doOnCancel` es la aserción sobre la traza. En 7.5c las pruebas del flujo no fallaron porque usan la constante `DEMORA`; las del servicio sí, porque fijan 199 ms. En 7.6 además falló la prueba de error: con flatMap INC-003 se consulta en paralelo y aparece en la traza.

## Fase 8. Organización de evidencias y entrega

- **17:56** | README con datos generales, comandos, bitácora resumida, solución, trazas, pruebas, mutación, análisis, evaluación, conclusiones, recomendaciones y registro de IA. Evidencias en `evidencias/`: bitácora, demostracion.txt, main-temporal-fase4.txt, main-temporal-fase5.txt, traza-exito/error/cancelacion.txt, mvn-test.txt, mutaciones.txt.
- **Esperado:** ZIP `LAB22_Mejia_Jefferson.zip` con pom.xml, src/, evidencias/ y README.md, sin target/, y `mvn test` aprobado desde una carpeta nueva.
- **Ocurrido:** ver la salida de la verificación del ZIP (captura).
- **Ocurrido:** `verify.ps1 -Zip` → ZIP sin target/, `mvn test` 7/7 desde carpeta nueva, RESULTADO: TODO OK.
