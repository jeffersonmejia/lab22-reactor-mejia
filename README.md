# Laboratorio 2.2 — Flujos asíncronos con Project Reactor

## Datos generales

| | |
|---|---|
| Asignatura | Programación Avanzada (NRC 32808) |
| Práctica | Laboratorio 2.2: Flujos asíncronos con Project Reactor. Mono y Flux, consultas simuladas con demora no bloqueante, concatMap, señales y StepVerifier |
| Docente | Ing. John Javier Cruz Garzón, Mgtr. |
| Estudiante | Jefferson Mejia |
| Fecha | 2026-12-07 |
| Repositorio | https://github.com/jeffersonmejia/lab22-reactor-mejia _(actualizar si cambia)_ |

## Requisitos y comandos

- JDK 21 (probado con Oracle JDK 21.0.11) y Apache Maven 3.9 o superior (probado con 3.9.16).
- Dependencias: `reactor-bom` 2025.0.9 (reactor-core y reactor-test 3.8.9) y `junit-jupiter` 5.11.4. No usa Spring, bases de datos ni servicios externos.

Desde la raíz del proyecto, en PowerShell:

```powershell
[Console]::OutputEncoding = [Text.Encoding]::UTF8      # tildes correctas en la consola
mvn -v
mvn dependency:tree '-Dincludes=io.projectreactor'
mvn test                                                # 7 pruebas
mvn -q compile exec:java '-Dexec.mainClass=ec.edu.espe.pa.reactivo.Demostracion'
mvn -q compile exec:java '-Dexec.args=EXITO'       > evidencias/traza-exito.txt
mvn -q compile exec:java '-Dexec.args=ERROR'       > evidencias/traza-error.txt
mvn -q compile exec:java '-Dexec.args=CANCELACION' > evidencias/traza-cancelacion.txt
mvn test > evidencias/mvn-test.txt
```

Ajustes al `pom.xml` de la guía (ver bitácora, Fase 2): la clase principal del exec-maven-plugin se toma de la propiedad `exec.mainClass` (por defecto `App`) para que `-Dexec.mainClass=...Demostracion` funcione; y `.mvn/jvm.config` fija la salida estándar en UTF-8.

## Bitácora resumida

| Punto de control | Esperado | Observado | Diferencias y solución |
|---|---|---|---|
| PC1 entorno | Java 21, reactor-core/test, 1 prueba | Java 21.0.11, Maven 3.9.16, Reactor 3.8.9, 1/1 | — |
| PC2 demostración | "Mono definido" antes de onSubscribe; dato en parallel-N | Coincide | `-Dexec.mainClass` era ignorado por el `<mainClass>` fijo del pom → propiedad. Tildes corruptas → UTF-8. `take(3)` sí cancela en Reactor 3.8.9 (la guía esperaba que no) → se comprobó con `take(4)` |
| PC3 modelo y traza | `INC-002 - EN_PROCESO`, nulos rechazados, columnas alineadas | Coincide | — |
| PC4 consulta simulada | Nada sin suscribirse; dato ~200 ms después en parallel-N | 0 líneas sin suscribirse; dato a +218 ms en parallel-1; error de INC-002 a +221 ms | Primer evento en t=110 ms por carga de clases |
| PC5 concatMap | INICIO tras el DATO anterior, cada ~200 ms | 356 / 566 / 769 ms; con flatMap 370 / 370 / 372 ms | Restauración con `git checkout` falló (archivo no versionado) → se restauró a mano; lección: commit antes de mutar |
| PC6 escenarios | Trazas de éxito, error y cancelación | Coinciden con lo esperado | Hilo principal llamado `App.main()` (exec:java) en lugar de `main` |
| PC7 pruebas | 7 pruebas aprobadas; mutaciones detectadas | 7/7; las 4 mutaciones fallan | — |

Detalle completo, con predicciones, en `evidencias/bitacora.md`.

## Descripción de la solución

| Clase | Responsabilidad |
|---|---|
| `modelo.EstadoIncidencia` / `modelo.Incidencia` | Enum de estados y record inmutable que valida `id` y `estado` no nulos y produce su línea `ID - ESTADO`. |
| `traza.Traza` | Formatea y guarda (en `CopyOnWriteArrayList`, segura entre hilos) cada evento con escenario, evento, id, tiempo relativo e hilo. Su reloj es un `Scheduler`: tiempo real en App, tiempo virtual en las pruebas. |
| `servicio.ServicioIncidencias` | `consultar(id)` devuelve `Mono<Incidencia>`: `Mono.delay(200 ms)` → `flatMap(buscar)` y registra INICIO_CONSULTA al suscribirse. En modo `FALLO_INC_002`, INC-002 termina con `IllegalStateException("Consulta fallida: INC-002")` como señal de error. |
| `flujo.FlujoResumenes` | `resumenes()` devuelve, sin suscribirse, `Flux.fromIterable(IDS).concatMap(consultar).map(resumen)` con los cinco `doOn*` al final de la cadena. |
| `App` | Consumidor: elige el escenario, se suscribe con un `BaseSubscriber` (cancela tras la primera línea en CANCELACION) y espera en el borde del programa con un `CountDownLatch` con tiempo máximo. |

**Demora sin bloquear:** `Mono.delay` programa un aviso en `Schedulers.parallel()` y libera el hilo de inmediato; cuando vence, la canalización continúa en un hilo `parallel-N`. Ningún operador de la canalización usa `Thread.sleep`, `block`, `blockFirst` ni `blockLast`. La única espera (`CountDownLatch.await` y la ventana de 600 ms de observación) está en `App`, fuera de la canalización, para que la JVM no termine antes de que lleguen las señales (los hilos `parallel-N` son demonio).

## Trazas

**Éxito** (`evidencias/traza-exito.txt`)

```
escenario=EXITO | evento=SUSCRIPCION         | id=-       | t= 126 ms | hilo=ec.edu.espe.pa.reactivo.App.main()
escenario=EXITO | evento=INICIO_CONSULTA     | id=INC-001 | t= 134 ms | hilo=ec.edu.espe.pa.reactivo.App.main()
escenario=EXITO | evento=MAIN_LIBRE          | id=-       | t= 140 ms | hilo=ec.edu.espe.pa.reactivo.App.main()
escenario=EXITO | evento=DATO_EMITIDO        | id=INC-001 | t= 359 ms | hilo=parallel-1 | detalle=INC-001 - ABIERTA
escenario=EXITO | evento=CONSUMIDOR_RECIBE   | id=INC-001 | t= 359 ms | hilo=parallel-1 | detalle=INC-001 - ABIERTA
escenario=EXITO | evento=INICIO_CONSULTA     | id=INC-002 | t= 360 ms | hilo=parallel-1
escenario=EXITO | evento=DATO_EMITIDO        | id=INC-002 | t= 574 ms | hilo=parallel-2 | detalle=INC-002 - EN_PROCESO
escenario=EXITO | evento=CONSUMIDOR_RECIBE   | id=INC-002 | t= 574 ms | hilo=parallel-2 | detalle=INC-002 - EN_PROCESO
escenario=EXITO | evento=INICIO_CONSULTA     | id=INC-003 | t= 574 ms | hilo=parallel-2
escenario=EXITO | evento=DATO_EMITIDO        | id=INC-003 | t= 778 ms | hilo=parallel-3 | detalle=INC-003 - CERRADA
escenario=EXITO | evento=CONSUMIDOR_RECIBE   | id=INC-003 | t= 778 ms | hilo=parallel-3 | detalle=INC-003 - CERRADA
escenario=EXITO | evento=FINALIZACION        | id=-       | t= 778 ms | hilo=parallel-3
escenario=EXITO | evento=CONSUMIDOR_COMPLETA | id=-       | t= 778 ms | hilo=parallel-3
```

Cada consulta empieza cuando llega el dato anterior y los datos salen cada ~200 ms en orden; termina con FINALIZACION y CONSUMIDOR_COMPLETA.

**Error** (`evidencias/traza-error.txt`)

```
escenario=ERROR | evento=SUSCRIPCION         | id=-       | t= 138 ms | hilo=ec.edu.espe.pa.reactivo.App.main()
escenario=ERROR | evento=INICIO_CONSULTA     | id=INC-001 | t= 147 ms | hilo=ec.edu.espe.pa.reactivo.App.main()
escenario=ERROR | evento=MAIN_LIBRE          | id=-       | t= 147 ms | hilo=ec.edu.espe.pa.reactivo.App.main()
escenario=ERROR | evento=DATO_EMITIDO        | id=INC-001 | t= 368 ms | hilo=parallel-1 | detalle=INC-001 - ABIERTA
escenario=ERROR | evento=CONSUMIDOR_RECIBE   | id=INC-001 | t= 368 ms | hilo=parallel-1 | detalle=INC-001 - ABIERTA
escenario=ERROR | evento=INICIO_CONSULTA     | id=INC-002 | t= 371 ms | hilo=parallel-1
escenario=ERROR | evento=ERROR               | id=-       | t= 581 ms | hilo=parallel-2 | detalle=IllegalStateException: Consulta fallida: INC-002
escenario=ERROR | evento=CONSUMIDOR_ERROR    | id=-       | t= 581 ms | hilo=parallel-2 | detalle=Consulta fallida: INC-002
```

INC-001 llega; INC-002 falla después de su demora; el error es terminal: no hay INC-003 ni FINALIZACION.

**Cancelación** (`evidencias/traza-cancelacion.txt`)

```
escenario=CANCELACION | evento=SUSCRIPCION         | id=-       | t= 136 ms | hilo=ec.edu.espe.pa.reactivo.App.main()
escenario=CANCELACION | evento=INICIO_CONSULTA     | id=INC-001 | t= 151 ms | hilo=ec.edu.espe.pa.reactivo.App.main()
escenario=CANCELACION | evento=MAIN_LIBRE          | id=-       | t= 151 ms | hilo=ec.edu.espe.pa.reactivo.App.main()
escenario=CANCELACION | evento=DATO_EMITIDO        | id=INC-001 | t= 379 ms | hilo=parallel-1 | detalle=INC-001 - ABIERTA
escenario=CANCELACION | evento=CONSUMIDOR_RECIBE   | id=INC-001 | t= 381 ms | hilo=parallel-1 | detalle=INC-001 - ABIERTA
escenario=CANCELACION | evento=CANCELACION         | id=-       | t= 381 ms | hilo=parallel-1
escenario=CANCELACION | evento=CONSUMIDOR_CANCELA  | id=-       | t= 382 ms | hilo=parallel-1
escenario=CANCELACION | evento=FIN_OBSERVACION     | id=-       | t= 997 ms | hilo=ec.edu.espe.pa.reactivo.App.main()
```

El consumidor cancela al recibir INC-001; la cancelación sube hasta `doOnCancel` antes de `hookOnCancel`; no se inicia INC-002, no hay FINALIZACION y en 600 ms de observación no llega nada.

## Pruebas

| Prueba | Caso | Esperado | Obtenido |
|---|---|---|---|
| `ReactorDisponibleTest.reactorYReactorTestEstanDisponibles` | Humo | A, B y fin | Aprobada |
| `ServicioIncidenciasTest.laDemoraIniciaAlSuscribirseYDura200Ms` | Consulta NORMAL | nada en 199 ms; INC-001 a los 200 ms; completa | Aprobada |
| `ServicioIncidenciasTest.enModoDePruebaInc002FallaDespuesDeSuDemora` | Consulta FALLO | nada en 199 ms; `IllegalStateException` "Consulta fallida: INC-002" | Aprobada |
| `ServicioIncidenciasTest.definirLaConsultaNoLaEjecuta` | Perezosidad | traza vacía sin suscribirse | Aprobada |
| `FlujoResumenesTest.exitoEmiteLasTresLineasEnOrdenYCompleta` | Éxito | 3 líneas en orden, una cada 200 ms; onComplete | Aprobada |
| `FlujoResumenesTest.errorEnInc002SePropagaYNoSeEmiteInc003` | Error | INC-001 y error con tipo y mensaje; traza sin INC-003 | Aprobada |
| `FlujoResumenesTest.cancelacionTrasLaPrimeraLineaLlegaALaFuente` | Cancelación | INC-001, `thenCancel`; `assertWasCancelled`; sin INICIO_CONSULTA de INC-002; CANCELACION en la traza | Aprobada |

`mvn test`: **Tests run: 7, Failures: 0, Errors: 0, Skipped: 0 — BUILD SUCCESS** (`evidencias/mvn-test.txt`). Todas usan `StepVerifier.withVirtualTime` con el flujo construido dentro del proveedor y `verify(Duration.ofSeconds(2))`.

**Mutación manual** (`evidencias/mutaciones.txt`; el código se restauró tras cada una y volvió a 7/7):

| Mutación | Pruebas que fallan |
|---|---|
| concatMap → flatMap (7.6) | éxito (`Unexpected completion during a no-event expectation`), cancelación (`No debe iniciarse la consulta de INC-002`) y error (`La traza no debe mencionar INC-003`) |
| Mensaje del error cambiado | error del flujo y error del servicio (`expected: <Consulta fallida: INC-002> but was: ...`) |
| Sin `doOnCancel` | cancelación (`doOnCancel debe registrar CANCELACION`) |
| DEMORA = 100 ms | las dos consultas del servicio (`expected no event`) |

## Preguntas de análisis

### 1. ¿Por qué definir un Mono o un Flux no ejecuta su código? ¿En qué momento y en qué hilo ocurre cada señal?

Un Mono o un Flux es una **descripción** de la canalización: cada operador (`delay`, `map`, `doOnSubscribe`) devuelve un nuevo publicador que envuelve al anterior, pero nadie pide datos hasta que un suscriptor llama a `subscribe()`. Recién entonces la suscripción sube por la cadena hasta la fuente y la fuente empieza a emitir. Por eso en `evidencias/demostracion.txt` la línea `Mono definido; todavía no hay suscripción` aparece **antes** que `onSubscribe`, y la demora de 200 ms empieza a contar al suscribirse, no al definir.

| Señal (Demostracion) | Momento | Hilo |
|---|---|---|
| `onSubscribe` del Mono | al llamar a `subscribe()` | hilo principal de `exec:java` (`...Demostracion.main()`) |
| `main sigue libre…` | inmediatamente después de `subscribe()` | hilo principal |
| `onNext 10`, `onNext 20`, `onError falla en 3` | sincrónicos al suscribirse a `Flux.just` | hilo principal |
| `Recibido: hola desde parallel-1` | ~200 ms después, cuando vence `Mono.delay` | `parallel-1` (Schedulers.parallel) |

### 2. ¿Por qué concatMap conserva el orden de las consultas? Comparación con flatMap

`concatMap` se suscribe a un solo publicador interno a la vez: pide el siguiente identificador **recién cuando la consulta anterior completó**. Por eso las líneas salen en el mismo orden que los ids y cada consulta empieza al terminar la anterior. `flatMap` se suscribe a todos los publicadores internos de inmediato y reenvía los datos en el orden en que terminan.

Tiempos reales (`evidencias/main-temporal-fase5.txt`):

| Evento | concatMap | flatMap |
|---|---|---|
| INICIO INC-001 / 002 / 003 | 127 / 358 / 566 ms | 135 / 135 / 148 ms |
| DATO INC-001 / 002 / 003 | 356 / 566 / 769 ms | 370 / 370 / 372 ms |
| Duración aproximada | ~640 ms (3 × 200) | ~230 ms (1 × 200) |

La prueba que detecta la diferencia es `exitoEmiteLasTresLineasEnOrdenYCompleta`: después de INC-001 exige `expectNoEvent(199 ms)`; con flatMap INC-002 ya llegó en ese instante y la prueba falla. También falla `cancelacionTrasLaPrimeraLineaLlegaALaFuente`, porque con flatMap aparece INICIO_CONSULTA de INC-002 antes de cancelar.

### 3. ¿En qué se distinguen la cancelación y la finalización normal?

| | Finalización normal (EXITO) | Cancelación (CANCELACION) |
|---|---|---|
| Quién la origina | la fuente: ya no tiene más datos | el consumidor: `cancel()` en `hookOnNext` |
| Sentido | baja de la fuente al consumidor (`onComplete`) | sube del consumidor a la fuente (`cancel`) |
| Eventos en la traza | FINALIZACION → CONSUMIDOR_COMPLETA | CANCELACION → CONSUMIDOR_CANCELA |
| Datos recibidos | los tres | solo INC-001 |

Después de cancelar no hay `onComplete` porque la fuente nunca llegó a su final: el consumidor dejó de pedir datos y la suscripción se cortó. `onComplete`, `onError` y `cancel` son mutuamente excluyentes. En la traza, CANCELACION (381 ms) aparece antes que CONSUMIDOR_CANCELA (382 ms) porque `BaseSubscriber.cancel()` primero cancela aguas arriba (donde está `doOnCancel`) y después llama a `hookOnCancel`. Tampoco hay INICIO_CONSULTA de INC-002: concatMap no pidió el siguiente id.

### 4. ¿Qué indican los tiempos y los hilos de las trazas?

- **Tiempos:** en EXITO los datos llegan a 359, 574 y 778 ms: separados ~200 ms, uno detrás de otro (concatMap). En ERROR el error llega ~210 ms después de INICIO_CONSULTA de INC-002: también espera su demora.
- **Hilos:** SUSCRIPCION, el primer INICIO_CONSULTA y MAIN_LIBRE ocurren en el hilo que llama a `subscribe` (`App.main()`); los datos llegan en `parallel-1/2/3`, los hilos de `Schedulers.parallel()` donde `Mono.delay` entrega su señal. Las consultas 2 y 3 empiezan en el hilo `parallel-N` que entregó el dato anterior.
- **Un cambio de hilo no basta:** también se podría pasar a otro hilo y luego dormirlo con `Thread.sleep`, lo cual bloquea. Lo que respalda que la espera es no bloqueante es: (1) `MAIN_LIBRE` aparece a 140 ms, antes del primer dato (359 ms): `subscribe` devolvió el control de inmediato; (2) el código de la canalización no contiene `Thread.sleep`, `block()`, `blockFirst()` ni `blockLast()` (la única espera está en `App`, en el borde, fuera de la canalización); (3) las pruebas con tiempo virtual avanzan 600 ms de demoras sin esperar: si hubiera un `sleep` real, el reloj virtual no podría saltarlo.

## Preguntas de evaluación

**1. ¿Qué diferencia hay entre Mono y Flux, y por qué la consulta devuelve `Mono<Incidencia>` mientras el resumen devuelve `Flux<String>`?**
Mono emite como máximo un valor y luego termina (o falla); Flux emite cero o más valores. Consultar un id produce una sola incidencia (o un error), por eso `Mono<Incidencia>`. El resumen recorre tres ids y produce una línea por cada uno, por eso `Flux<String>`; `concatMap` aplana los tres Mono en un solo Flux.

**2. ¿Por qué `Mono.delay` no bloquea un hilo mientras `Thread.sleep()` sí? ¿Qué pasaría con los hilos parallel-N si usara `Thread.sleep()` en la canalización?**
`Mono.delay` solo programa una tarea en el `Scheduler` y devuelve el control; ningún hilo queda esperando, y al vencer el plazo un hilo libre continúa la canalización. `Thread.sleep()` detiene el hilo actual durante todo el plazo. Dentro de la canalización ocuparía hilos `parallel-N`, que son pocos (uno por núcleo) y compartidos por toda la aplicación: con varias consultas se agotarían y todo el procesamiento reactivo se atascaría. Además rompería el tiempo virtual de las pruebas.

**3. ¿Por qué en el escenario de error no se emite una línea para INC-003? ¿Qué cambiaría con `onErrorResume` dentro de concatMap o después de él?**
`onError` es una señal terminal: cuando la consulta de INC-002 falla, concatMap propaga el error, cancela la fuente de ids y el flujo termina; INC-003 nunca se consulta. Con `onErrorResume` **dentro** de concatMap (aplicado al Mono de INC-002) el error se reemplaza por un valor alternativo, el Mono interno completa y concatMap sigue con INC-003: el flujo termina con onComplete. Con `onErrorResume` **después** de concatMap el flujo original ya terminó por el error: se emitiría el valor de reemplazo y se completaría, pero INC-003 tampoco se consultaría.

**4. ¿Por qué `doOnCancel` debe ubicarse aguas arriba del punto donde el consumidor deja de pedir datos? Ejemplo en el que no se ejecuta.**
La cancelación viaja del consumidor hacia la fuente; solo la ven los operadores que están entre el punto que cancela y la fuente. En `Flux.just("A","B","C").take(1).doOnCancel(...)` el `take(1)` cancela hacia arriba, pero hacia abajo envía onComplete, así que el `doOnCancel` posterior nunca se ejecuta (comprobado en el Paso 2.2). Por eso en `resumenes()` los `doOn*` están dentro del método, aguas arriba del `BaseSubscriber` que cancela.

**5. ¿Qué ventajas ofrece `StepVerifier.withVirtualTime` frente a esperar en tiempo real, y por qué el flujo debe construirse dentro del proveedor?**
Las pruebas avanzan 600 ms de demoras en milisegundos (las 7 corren en ~0.5 s) y son deterministas: los tiempos son exactos (200/400/600 ms) y no dependen de la carga de la máquina, lo que permite afirmar con `expectNoEvent(199 ms)` que nada llega antes de tiempo. `withVirtualTime` reemplaza los Schedulers por un `VirtualTimeScheduler` justo antes de llamar al proveedor; si el flujo se construyera antes, `Mono.delay` ya habría capturado el `Schedulers.parallel()` real y la prueba esperaría tiempo real o se quedaría colgada.

**6. ¿Qué confirma `PublisherProbe.assertWasCancelled()` que no confirma `thenCancel()` por sí solo?**
`thenCancel()` solo hace que el suscriptor de la prueba envíe la cancelación; no comprueba que haya llegado a alguna parte. `assertWasCancelled()` verifica, desde el lado del publicador envuelto, que la señal de cancelación efectivamente llegó aguas arriba hasta el flujo. Combinada con la traza (CANCELACION registrada y ningún INICIO_CONSULTA de INC-002) demuestra que la fuente dejó de trabajar.

## Reflexión personal

> Redactada con apoyo de IA a partir de los incidentes reales registrados en la bitácora.

- **Paso que más costó:** la Fase 2. El comando de la guía para ejecutar `Demostracion` corría `App`, porque el `<mainClass>` fijo del pom anula `-Dexec.mainClass`, y la consola mostraba las tildes corruptas. Hubo que entender cómo Maven resuelve la configuración del plugin antes de poder ver una sola señal.
- **Error que más enseñó:** el experimento con `take(3)`. La guía esperaba que no hubiera cancelación y la ejecución mostró lo contrario: `take(n)` cancela la fuente en cuanto recibe el n-ésimo dato. Enseñó a confiar en la traza real más que en lo esperado y a comprobarlo con un caso adicional (`take(4)`).
- **Qué haría distinto:** escribir la predicción en la bitácora **antes** de cada ejecución (en este laboratorio no se hizo), hacer commit antes de cada mutación (una restauración con `git checkout` falló porque el archivo no estaba versionado) y fijar UTF-8 y la clase principal del pom desde la Fase 1.

## Conclusiones

- Un flujo de Reactor es perezoso: definirlo no ejecuta nada; la suscripción lo pone en marcha, y la demora de `Mono.delay` cuenta desde ese momento.
- `concatMap` garantiza orden y secuencia (una consulta cada ~200 ms, ~600 ms en total), a costa de no aprovechar el paralelismo que daría `flatMap` (~200 ms, sin orden garantizado).
- Datos, error, finalización y cancelación se distinguen claramente en las trazas: error y finalización bajan desde la fuente y son terminales; la cancelación sube desde el consumidor y no produce onComplete.
- StepVerifier con tiempo virtual permite comprobar tiempos exactos de forma rápida y determinista, y la mutación manual demostró que las pruebas detectan cambios de operador, mensaje, demora y observación de la cancelación.

## Recomendaciones

- Devolver Mono/Flux sin suscribirse en los métodos de negocio y dejar la suscripción al consumidor.
- Simular la latencia con operadores de Reactor y reservar cualquier espera bloqueante para el borde del programa.
- Ubicar los `doOn*` conscientemente (aguas arriba del punto que cancela) y registrar desde las señales con estructuras seguras entre hilos.
- Hacer commit antes de cualquier mutación o experimento, para restaurar con `git checkout`.
- Con `exec:java`, no fijar `<mainClass>` en la configuración del plugin si se necesita ejecutar otras clases con `-Dexec.mainClass`.

## Registro de uso de inteligencia artificial

| Campo | Detalle |
|---|---|
| Herramienta | Claude Code (Anthropic), en VS Code |
| Objetivo | Acelerar la implementación del laboratorio, la ejecución de los puntos de control y la organización de evidencias. |
| Prompt relevante | "Lee la guía del Laboratorio 2.2 … termínalo." |
| Sugerencias aplicadas | La IA escribió el código de los TODO (`Incidencia`, `Traza`, `ServicioIncidencias`, `FlujoResumenes`, `App`, pruebas 7.2–7.4), ejecutó los puntos de control, las mutaciones y los escenarios, y redactó el borrador de la bitácora y de este README con las salidas reales. |
| Cómo se verificó | Con `mvn test` (7/7), con las tres trazas reales comparadas contra la referencia de la guía y con la mutación manual (las 4 mutaciones hacen fallar las pruebas esperadas y el código se restauró a 7/7). |
| Cambio realizado por el estudiante | Dirigió el proceso: proporcionó la guía transcrita, configuró la identidad de Git y decidió el alcance de la delegación. El código, la bitácora y este README (incluida la reflexión) fueron redactados por la IA. |
| Limitaciones / sugerencias descartadas | La guía espera que con `take(3)` no haya cancelación; la ejecución real con Reactor 3.8.9 mostró que sí la hay, y se documentó el resultado real en lugar del esperado. Se descartó el reto opcional (RECUPERACION) por no ser obligatorio. La IA no puede escribir las predicciones previas ni la reflexión personal: esos apartados quedan para el estudiante. |
