# Bitácora de desarrollo — Laboratorio 2.2

- Estudiante: Jefferson Mejia
- NRC: 32808
- Fecha de inicio: 2026-12-07

> Formato por paso: hora | qué se hizo | esperado | ocurrido | corrección.
> Desarrollo asistido por IA (Claude Code); ver el registro de uso de IA en el README.
> Los apartados **Mi predicción / mi explicación** los completa el estudiante con sus propias palabras.

## Fase 1. Preparación del proyecto

- **17:32–17:38** | Proyecto Maven `ec.edu.espe.pa:lab22-reactor-mejia`, pom.xml de la guía (reactor-bom 2025.0.9, junit-jupiter 5.11.4, surefire 3.5.2, exec 3.5.0) y `ReactorDisponibleTest`.
- **Esperado:** Java 21 en `mvn -v`; reactor-core y reactor-test en el árbol; 1 prueba aprobada.
- **Ocurrido:** Apache Maven 3.9.16, Java 21.0.11 (Oracle); `reactor-core:jar:3.8.9:compile`, `reactor-test:jar:3.8.9:test`; `Tests run: 1, Failures: 0, Errors: 0`, BUILD SUCCESS. Primera ejecución 57 s (descarga de dependencias).
- **Corrección:** ninguna.
