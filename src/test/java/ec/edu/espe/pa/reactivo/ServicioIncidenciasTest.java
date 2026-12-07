package ec.edu.espe.pa.reactivo;

import ec.edu.espe.pa.reactivo.modelo.EstadoIncidencia;
import ec.edu.espe.pa.reactivo.modelo.Incidencia;
import ec.edu.espe.pa.reactivo.servicio.ModoSimulacion;
import ec.edu.espe.pa.reactivo.servicio.ServicioIncidencias;
import ec.edu.espe.pa.reactivo.traza.Traza;
import org.junit.jupiter.api.Test;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ServicioIncidenciasTest {

    private static final Duration TIEMPO_MAXIMO = Duration.ofSeconds(2);

    private static ServicioIncidencias servicio(ModoSimulacion modo) {
        return new ServicioIncidencias(modo, new Traza("SERVICIO", Schedulers.parallel()));
    }

    @Test
    void laDemoraIniciaAlSuscribirseYDura200Ms() {
        StepVerifier.withVirtualTime(() -> servicio(ModoSimulacion.NORMAL).consultar("INC-001"))
                .expectSubscription()
                .expectNoEvent(Duration.ofMillis(199))
                .thenAwait(Duration.ofMillis(1))
                .expectNext(new Incidencia("INC-001", EstadoIncidencia.ABIERTA))
                .expectComplete()
                .verify(TIEMPO_MAXIMO);
    }

    @Test
    void enModoDePruebaInc002FallaDespuesDeSuDemora() {
        StepVerifier.withVirtualTime(() -> servicio(ModoSimulacion.FALLO_INC_002).consultar("INC-002"))
                .expectSubscription()
                .expectNoEvent(Duration.ofMillis(199))
                .thenAwait(Duration.ofMillis(1))
                .expectErrorSatisfies(e -> {
                    assertInstanceOf(IllegalStateException.class, e);
                    assertEquals("Consulta fallida: INC-002", e.getMessage());
                })
                .verify(TIEMPO_MAXIMO);
    }

    @Test
    void definirLaConsultaNoLaEjecuta() {
        Traza traza = new Traza("PEREZOSO", Schedulers.parallel());
        new ServicioIncidencias(ModoSimulacion.NORMAL, traza).consultar("INC-001");   // sin suscribirse
        assertTrue(traza.lineas().isEmpty(), "Definir la consulta no debe registrar nada");
    }
}
