package ec.edu.espe.pa.reactivo;

import ec.edu.espe.pa.reactivo.flujo.FlujoResumenes;
import ec.edu.espe.pa.reactivo.servicio.ModoSimulacion;
import ec.edu.espe.pa.reactivo.servicio.ServicioIncidencias;
import ec.edu.espe.pa.reactivo.traza.Traza;
import reactor.core.publisher.BaseSubscriber;
import reactor.core.publisher.SignalType;
import reactor.core.scheduler.Schedulers;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public class App {

    public static void main(String[] args) throws InterruptedException {
        String escenario = args.length > 0 ? args[0].toUpperCase() : "TODOS";
        switch (escenario) {
            case "EXITO"       -> ejecutar("EXITO", ModoSimulacion.NORMAL, false);
            case "ERROR"       -> ejecutar("ERROR", ModoSimulacion.FALLO_INC_002, false);
            case "CANCELACION" -> ejecutar("CANCELACION", ModoSimulacion.NORMAL, true);
            default -> System.out.println("Use EXITO, ERROR o CANCELACION");
        }
    }

    static void ejecutar(String escenario, ModoSimulacion modo, boolean cancelarTrasPrimera)
            throws InterruptedException {
        Traza traza = new Traza(escenario, Schedulers.parallel());
        FlujoResumenes flujo = new FlujoResumenes(new ServicioIncidencias(modo, traza), traza);
        CountDownLatch fin = new CountDownLatch(1);

        flujo.resumenes().subscribe(new BaseSubscriber<String>() {
            @Override
            protected void hookOnNext(String linea) {
                traza.registrar("CONSUMIDOR_RECIBE", linea.substring(0, 7), linea);
                if (cancelarTrasPrimera) {
                    cancel();                                   // deja de solicitar datos
                }
            }

            @Override
            protected void hookOnComplete() {
                traza.registrar("CONSUMIDOR_COMPLETA", null);
            }

            @Override
            protected void hookOnError(Throwable e) {
                traza.registrar("CONSUMIDOR_ERROR", null, e.getMessage());
            }

            @Override
            protected void hookOnCancel() {
                traza.registrar("CONSUMIDOR_CANCELA", null);
            }

            @Override
            protected void hookFinally(SignalType tipo) {
                fin.countDown();   // se ejecuta al completar, al fallar o al cancelar
            }
        });
        traza.registrar("MAIN_LIBRE", null);            // si aparece pronto, subscribe no bloqueó a main

        // Espera en el borde del programa, fuera de la canalización y con tiempo máximo
        if (!fin.await(5, TimeUnit.SECONDS)) {
            traza.registrar("TIEMPO_MAXIMO", null);
        }
        if (cancelarTrasPrimera) {
            // Ventana de observación en main: comprueba que no llegan más datos
            TimeUnit.MILLISECONDS.sleep(600);
            traza.registrar("FIN_OBSERVACION", null);
        }
    }
}
