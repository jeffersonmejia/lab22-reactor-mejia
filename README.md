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
