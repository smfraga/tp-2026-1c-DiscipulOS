// IO - tiago e ilo

#include "io.h"

int main(int argc, char *argv[])
{
    error_argumentos(argc, 2);

    t_config *config;
    char *archivo_config = argv[1];

    t_tipo_io tipo = obtener_tipo_io(argv[2]);

    if (tipo == INVALID_IO)
    {
        printf("Error: No recibí un tipo de IO válido. Recibí: %s\n", argv[2]);
        return 1; // Cortamos el main con un error (1) de forma limpia
    }

    config = procesar_config(archivo_config);
    t_log_level log_level = procesar_log_level(config);

    logger = iniciar_logger("io.log", "IO", log_level);

    log_debug(logger, "Tipo de IO: %d", tipo);

    int conexion_kernel_scheduler = conectar_con_modulo("IP_KERNEL_SCHEDULER", "PUERTO_KERNEL_SCHEDULER", config);

    log_info(logger, "## Conectado a Kernel Scheduler");

    handshake(conexion_kernel_scheduler, tipo);

    escuchar_kernel_scheduler(conexion_kernel_scheduler, tipo);

    liberar_conexion(conexion_kernel_scheduler);
    log_destroy(logger);
    config_destroy(config);

    return 0;
}

void handshake(int conexion, t_tipo_io tipo)
{
    t_paquete *paquete = crear_paquete(HANDSHAKE_IO);

    // Le empaquetamos qué tipo de IO somos (0 = SLEEP, 1 = STDIN, 2 = STDOUT)
    agregar_a_paquete(paquete, &tipo, sizeof(t_tipo_io));

    enviar_paquete(paquete, conexion);
    eliminar_paquete(paquete);
}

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

        switch (cod_op)
        {
        case SLEEP:
        {

            t_list *paquete = recibir_paquete(conexion);
            int pid = *(int *)list_get(paquete, 0);
            int tiempo_ms = *(int *)list_get(paquete, 1);

            log_info(logger, "## PID: %d - Inicio de IO", pid);
            log_info(logger, "## PID: %d - Haciendo sleep por %d milisegundos.", pid, tiempo_ms);

            usleep(tiempo_ms * 1000);

            log_info(logger, "## PID: %d - Fin de IO", pid);

            t_paquete *paquete_respuesta = crear_paquete(T_SLEEP);
            agregar_a_paquete(paquete_respuesta, &pid, sizeof(int));
            enviar_paquete(paquete_respuesta, conexion);
            eliminar_paquete(paquete_respuesta);

            list_destroy_and_destroy_elements(paquete, free);
            break;
        }
        case STDIN:
        {
            t_list *paquete = recibir_paquete(conexion);
            int pid = *(int *)list_get(paquete, 0);
            int tamanio_a_leer = *(int *)list_get(paquete, 1);

            log_info(logger, "## PID: %d - Inicio de IO", pid);

            // --- ARREGLO: Logueamos obligatoriamente en el archivo ---
            log_info(logger, "## PID: %d - Ingrese %d caracteres:", pid, tamanio_a_leer);

            // Mostramos un prompt más limpio en la consola
            char *prompt = string_from_format("Ingrese %d caracteres: ", tamanio_a_leer);
            char *linea_leida = readline(prompt);
            free(prompt);

            // --- DEFENSA CONTRA CTRL+D (EOF) ---
            if (linea_leida == NULL)
            {
                linea_leida = string_new(); // Le asignamos una cadena vacía "" para que no rompa
            }
            // -----------------------------------

            char *texto_formateado = malloc(tamanio_a_leer);
            memset(texto_formateado, '\0', tamanio_a_leer);

            int longitud_leida = strlen(linea_leida);

            int bytes_a_copiar = longitud_leida > tamanio_a_leer ? tamanio_a_leer : longitud_leida;
            memcpy(texto_formateado, linea_leida, bytes_a_copiar);

            free(linea_leida);

            log_info(logger, "## PID: %d - Fin de IO", pid);

            t_paquete *paquete_respuesta = crear_paquete(T_STDIN);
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
            t_list *paquete = recibir_paquete(conexion);
            int pid = *(int *)list_get(paquete, 0);
            char *texto_a_imprimir = (char *)list_get(paquete, 1);

            log_info(logger, "## PID: %d - Inicio de IO", pid);
            log_info(logger, "## PID: %d - %s", pid, texto_a_imprimir);

            log_info(logger, "## PID: %d - Fin de IO", pid);

            t_paquete *paquete_respuesta = crear_paquete(T_STDOUT);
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
        return T_STDIN;
    }
    else if (strcmp(tipo_string, "STDOUT") == 0)
    {
        return T_STDOUT;
    }
    else if (strcmp(tipo_string, "SLEEP") == 0)
    {
        return T_SLEEP;
    }
    else
    {
        printf("No recibí un tipo de IO válido \n");
        return INVALID_IO;
    }
}