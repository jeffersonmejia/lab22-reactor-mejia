package ec.edu.espe.pa.reactivo;

import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;
import java.time.Duration;

class ReactorDisponibleTest {

    @Test
    void reactorYReactorTestEstanDisponibles() {
        StepVerifier.create(Flux.just("A", "B"))
                .expectNext("A", "B")
                .expectComplete()
                .verify(Duration.ofSeconds(2));                        // tiempo máximo: nunca se queda trabada
    }
}
