# 02 - Promesas desde Cero (`MiPromesa`)

- **Nivel:** Medio
- **Qué hace:** Implementa desde cero la especificación de promesas (`MiPromesa`) con máquina de estados, resolución de *thenables*, cola de microtareas mediante `queueMicrotask` y los combinadores estáticos estándar.
- **Conceptos clave:**
  - Estados inmutables (`pending`, `fulfilled`, `rejected`) y encadenamiento con retorno de nueva promesa.
  - Procedimiento de resolución (`resolvePromise`) con detección de ciclos (`TypeError`) e interoperabilidad *thenable*.
  - Ejecución asíncrona garantizada con `queueMicrotask`.
  - Combinadores `all`, `race`, `allSettled`, `resolve`, `reject` y `finally` preservando valor/error.
- **Cómo ejecutarlo:**
  ```bash
  node index.mjs
  ```
