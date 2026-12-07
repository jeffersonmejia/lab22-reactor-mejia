# Laboratorio 2.2 — Flujos asíncronos con Project Reactor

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
