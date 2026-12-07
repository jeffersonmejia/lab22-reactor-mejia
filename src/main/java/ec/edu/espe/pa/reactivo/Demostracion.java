package ec.edu.espe.pa.reactivo;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;

public class Demostracion {
    public static void main(String[] args) throws InterruptedException {
        // 1) Definir no ejecuta: esta declaración no imprime nada ni inicia la demora
        Mono<String> saludo = Mono.delay(Duration.ofMillis(200))
                .map(tick -> "hola desde " + Thread.currentThread().getName())
                .doOnSubscribe(s -> System.out.println(
                        "onSubscribe en " + Thread.currentThread().getName()));
        System.out.println("Mono definido; todavía no hay suscripción");

        // 2) Señales de datos y de error en un Flux
        Flux<Integer> numeros = Flux.just(1, 2, 3)
                .map(n -> {
                    if (n == 3) throw new IllegalStateException("falla en " + n);
                    return n * 10;
                })
                .doOnNext(n -> System.out.println("onNext " + n))
                .doOnComplete(() -> System.out.println("onComplete"))   // no se ejecutará
                .doOnError(e -> System.out.println("onError " + e.getMessage()));

        // 3) Suscribirse enciende la canalización (continuación del main)
        CountDownLatch fin = new CountDownLatch(1);
        saludo.doFinally(senal -> fin.countDown())
              .subscribe(texto -> System.out.println("Recibido: " + texto));
        System.out.println("main sigue libre mientras corre la demora");
        numeros.subscribe(n -> { }, e -> { });   // el segundo lambda consume el error
        fin.await();   // espera en el borde del programa, fuera de la canalización
    }
}
