// IO - tiago e ilo

#include "io.h"

// --- Declaración de la nueva función ---
void escuchar_kernel_scheduler(int conexion, t_tipo_io tipo);

int main(int argc, char *argv[])
{

    error_argumentos(argc, 2);

    t_config *config;
    char *archivo_config = argv[1];

    // Asumo que cambiaste el tipo devuelto a t_tipo_io para que coincida con el enum
    t_tipo_io tipo = obtener_tipo_io(argv[2]);

    config = procesar_config(archivo_config);
    t_log_level log_level = procesar_log_level(config);

    logger = iniciar_logger("io.log", "IO", log_level);

    log_debug(logger, "Tipo de IO: %d", tipo);

    int conexion_kernel_scheduler = conectar_con_modulo("IP_KERNEL_SCHEDULER", "PUERTO_KERNEL_SCHEDULER", config);

    // Log obligatorio de la cátedra[cite: 6]
    log_info(logger, "## Conectado a Kernel Scheduler");

    // Le pasamos el 'tipo' al handshake
    handshake(conexion_kernel_scheduler, tipo);

    // --- NUEVO: Ponemos al módulo a trabajar ---
    escuchar_kernel_scheduler(conexion_kernel_scheduler, tipo);

    // Cuando el Kernel se desconecta, sale del while y limpiamos
    liberar_conexion(conexion_kernel_scheduler);
    log_destroy(logger);
    config_destroy(config);

    return 0;
}

// --- Handshake Actualizado ---
void handshake(int conexion, t_tipo_io tipo)
{
    t_paquete *paquete = crear_paquete(HANDSHAKE_IO);

    // Le empaquetamos qué tipo de IO somos (0 = SLEEP, 1 = STDIN, 2 = STDOUT)
    agregar_a_paquete(paquete, &tipo, sizeof(t_tipo_io));

    enviar_paquete(paquete, conexion);
    eliminar_paquete(paquete);
}

// --- El motor del IO ---
void escuchar_kernel_scheduler(int conexion, t_tipo_io tipo)
{
    while (1)
    {
        int cod_op = recibir_operacion(conexion);

        if (cod_op == -1)
        {
            log_error(logger, "Kernel Scheduler se desconectó.");
            return;
        }

        // Acá vamos a atajar los pedidos que nos mande el Kernel
        switch (cod_op)
        {
        case SLEEP:
        {
            // 1. Recibimos el paquete
            t_list *paquete = recibir_paquete(conexion);
            int pid = *(int *)list_get(paquete, 0);
            int tiempo_ms = *(int *)list_get(paquete, 1);

            // 2. Logs obligatorios de inicio
            log_info(logger, "## PID: %d - Inicio de IO", pid);
            log_info(logger, "## PID: %d - Haciendo sleep por %d milisegundos.", pid, tiempo_ms);

            // 3. Hacemos el trabajo
            usleep(tiempo_ms * 1000);

            // 4. Log obligatorio de fin
            log_info(logger, "## PID: %d - Fin de IO", pid);

            // 5. Le avisamos al Kernel Scheduler que terminamos
            // (Usamos el mismo op_code SLEEP como respuesta para que el KS sepa qué IO terminó)
            t_paquete *paquete_respuesta = crear_paquete(SLEEP);
            agregar_a_paquete(paquete_respuesta, &pid, sizeof(int));
            enviar_paquete(paquete_respuesta, conexion);
            eliminar_paquete(paquete_respuesta);

            list_destroy_and_destroy_elements(paquete, free);
            break;
        }
        case STDIN:
        {
            // (asumimos que el KS manda PID y tamaño)
            t_list *paquete = recibir_paquete(conexion);
            int pid = *(int *)list_get(paquete, 0);
            int tamanio_a_leer = *(int *)list_get(paquete, 1);

            log_info(logger, "## PID: %d - Inicio de IO", pid);

            char *prompt = string_from_format("## PID: %d - Ingrese %d caracteres: ", pid, tamanio_a_leer);
            char *linea_leida = readline(prompt);
            free(prompt);

            char *texto_formateado = malloc(tamanio_a_leer);
            memset(texto_formateado, '\0', tamanio_a_leer);

            int longitud_leida = strlen(linea_leida);

            int bytes_a_copiar = longitud_leida > tamanio_a_leer ? tamanio_a_leer : longitud_leida;
            memcpy(texto_formateado, linea_leida, bytes_a_copiar);

            free(linea_leida);

            // Log obligatorio
            log_info(logger, "## PID: %d - Fin de IO", pid);

            // Devolvemos el string al Kernel Scheduler
            t_paquete *paquete_respuesta = crear_paquete(STDIN);
            agregar_a_paquete(paquete_respuesta, &pid, sizeof(int));

            agregar_a_paquete(paquete_respuesta, texto_formateado, tamanio_a_leer);

            enviar_paquete(paquete_respuesta, conexion);
            eliminar_paquete(paquete_respuesta);

            free(texto_formateado);
            list_destroy_and_destroy_elements(paquete, free);
            break;
        }
        case STDOUT:
        {
            // 1. Recibimos el paquete
            t_list *paquete = recibir_paquete(conexion);
            int pid = *(int *)list_get(paquete, 0);
            char *texto_a_imprimir = (char *)list_get(paquete, 1);

            // 2. Logs obligatorios[cite: 6]
            log_info(logger, "## PID: %d - Inicio de IO", pid);
            log_info(logger, "## PID: %d - %s", pid, texto_a_imprimir);

            // 3. Log de fin[cite: 6]
            log_info(logger, "## PID: %d - Fin de IO", pid);

            // 4. Le avisamos al Kernel Scheduler que terminamos
            t_paquete *paquete_respuesta = crear_paquete(STDOUT);
            agregar_a_paquete(paquete_respuesta, &pid, sizeof(int));
            enviar_paquete(paquete_respuesta, conexion);
            eliminar_paquete(paquete_respuesta);

            list_destroy_and_destroy_elements(paquete, free);
            break;
        }
        default:
            log_warning(logger, "Operación desconocida: %d", cod_op);
            break;
        }
    }
}

t_tipo_io obtener_tipo_io(char *tipo_string)
{
    if (strcmp(tipo_string, "STDIN") == 0)
    {
        return STDIN;
    }
    else if (strcmp(tipo_string, "STDOUT") == 0)
    {
        return STDOUT;
    }
    else if (strcmp(tipo_string, "SLEEP") == 0)
    {
        return SLEEP;
    }
    else
    {
        printf("No recibí un tipo de IO válido \n");
        // Ojo acá: -1 no es un valor válido del enum. Podés hacer un exit(EXIT_FAILURE) directo.
        exit(EXIT_FAILURE);
    }
}