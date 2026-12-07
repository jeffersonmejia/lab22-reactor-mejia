package ec.edu.espe.pa.reactivo.servicio;

import ec.edu.espe.pa.reactivo.modelo.EstadoIncidencia;
import ec.edu.espe.pa.reactivo.modelo.Incidencia;
import ec.edu.espe.pa.reactivo.traza.Traza;
import reactor.core.publisher.Mono;
import java.time.Duration;
import java.util.Map;
import java.util.NoSuchElementException;

public class ServicioIncidencias {

    public static final Duration DEMORA = Duration.ofMillis(200);
    public static final String ID_QUE_FALLA = "INC-002";

    private static final Map<String, Incidencia> DATOS = Map.of(
            "INC-001", new Incidencia("INC-001", EstadoIncidencia.ABIERTA),
            "INC-002", new Incidencia("INC-002", EstadoIncidencia.EN_PROCESO),
            "INC-003", new Incidencia("INC-003", EstadoIncidencia.CERRADA));

    private final ModoSimulacion modo;
    private final Traza traza;

    public ServicioIncidencias(ModoSimulacion modo, Traza traza) {
        this.modo = modo;
        this.traza = traza;
    }

    public Mono<Incidencia> consultar(String id) {
        return Mono.delay(DEMORA)                                   // la espera inicia al suscribirse
                .flatMap(tick -> buscar(id))                        // se busca recién cuando vence la demora
                .doOnSubscribe(s -> traza.registrar("INICIO_CONSULTA", id));
    }

    private Mono<Incidencia> buscar(String id) {
        if (modo == ModoSimulacion.FALLO_INC_002 && ID_QUE_FALLA.equals(id)) {
            return Mono.error(new IllegalStateException("Consulta fallida: " + id));
        }
        Incidencia incidencia = DATOS.get(id);
        if (incidencia != null) {
            return Mono.just(incidencia);
        }
        return Mono.error(new NoSuchElementException("Incidencia no encontrada: " + id));
    }
}
