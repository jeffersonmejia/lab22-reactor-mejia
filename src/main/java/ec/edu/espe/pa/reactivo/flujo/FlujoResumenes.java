package ec.edu.espe.pa.reactivo.flujo;

import ec.edu.espe.pa.reactivo.modelo.Incidencia;
import ec.edu.espe.pa.reactivo.servicio.ServicioIncidencias;
import ec.edu.espe.pa.reactivo.traza.Traza;
import reactor.core.publisher.Flux;
import java.util.List;

public class FlujoResumenes {

    public static final List<String> IDS = List.of("INC-001", "INC-002", "INC-003");

    private final ServicioIncidencias servicio;
    private final Traza traza;

    public FlujoResumenes(ServicioIncidencias servicio, Traza traza) {
        this.servicio = servicio;
        this.traza = traza;
    }

    // Devuelve el flujo SIN suscribirse: el consumidor controla la suscripción
    public Flux<String> resumenes() {
        return Flux.fromIterable(IDS)
                .concatMap(servicio::consultar)                 // una consulta a la vez, en orden
                .map(Incidencia::resumen)
                .doOnSubscribe(s -> traza.registrar("SUSCRIPCION", null))
                .doOnNext(linea -> traza.registrar("DATO_EMITIDO", idDe(linea), linea))
                .doOnComplete(() -> traza.registrar("FINALIZACION", null))
                .doOnError(e -> traza.registrar("ERROR", null,
                        e.getClass().getSimpleName() + ": " + e.getMessage()))
                .doOnCancel(() -> traza.registrar("CANCELACION", null));
    }

    // Extrae el id de una línea como INC-001 - ABIERTA
    private static String idDe(String linea) {
        return linea.substring(0, linea.indexOf(" - "));
    }
}
