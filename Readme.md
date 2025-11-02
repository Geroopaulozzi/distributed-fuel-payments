# Trabajo Práctico 2 - Programación Concurrente - YPF Ruta
FIUBA – 2° Cuatrimestre 2025


| Alumno              | Padrón |
|---------------------|------|
| Tania Friedenberger | 108823 |
| Gerónimo Paulozzi   | 102340|
| josefina Marianelli Keichian                   |   106791|
| -                   |   -|

---

## Introducción
El sistema YPF Ruta permite a empresas centralizar el pago y control del gasto de combustible de su flota de vehículos.
Cada vehículo posee una tarjeta asociada a la cuenta principal de la empresa, con la cual puede cargar combustible en cualquiera de las más de 1600 estaciones distribuidas en el país.
El sistema factura mensualmente los consumos registrados por las tarjetas, y debe permitir que los administradores consulten los gastos y límites en tiempo real.

# Objetivo

Diseñar e implementar un conjunto de aplicaciones concurrentes y distribuidas en Rust, modelando el sistema YPF Ruta de forma segura y eficiente, garantizando:

- Consistencia en los saldos de las empresas y vehículos.

- Capacidad de operar con estaciones desconectadas temporalmente.

- Comunicación descentralizada entre actores.

- Minimización de tráfico en la red mediante proximidad geográfica.

- Uso de herramientas de concurrencia distribuida para coordinar actualizaciones de datos críticos.

# Diseño
![alt text](image.png)

| Actor                             | Descripción general                                                       | Tipo de proceso  |
| --------------------------------- | ------------------------------------------------------------------------- | ---------------- |
| **Vehículo**                      | Representa un vehículo con una tarjeta YPF Ruta asociada.                 | Cliente          |
| **Estación**                      | Administra múltiples surtidores y registra las ventas locales.            | Servidor         |
| **Surtidor**                      | Actor interno de la estación que procesa una carga de combustible.        | Subproceso       |
| **Gateway**                       | Punto de entrada y salida de mensajes externos.                           | Intermediario    |
| **Microservicio de Concurrencia** | Gestiona transacciones y exclusiones mutuas para actualización de saldos. | Servidor crítico |
| **Saldo Empresa**                 | Servidor persistente que mantiene el estado de cuenta de cada empresa.    | Nodo de datos    |


