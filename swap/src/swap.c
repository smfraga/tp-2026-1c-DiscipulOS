// SWAP - golsho y shirly

#include "../../utils/src/utils/hello.h"

char *swap_path;
int tamanio_bloque;
int tamanio_total;

void handshake(int tamanio_bloque, int tamanio_total, int conexion)
{
    t_paquete *paquete = crear_paquete(HANDSHAKE_SWAP);
    agregar_a_paquete(paquete, &tamanio_bloque, sizeof(int));
    agregar_a_paquete(paquete, &tamanio_total, sizeof(int));
    enviar_paquete(paquete, conexion);
    eliminar_paquete(paquete);
}

void escribir_bloque(int conexion)
{
    t_list *datos_escritura = recibir_paquete(conexion);

    int *num_bloque = list_get(datos_escritura, 0);
    void *contenido = list_get(datos_escritura, 1);

    log_info(logger, "## Escritura del bloque: %d", *num_bloque);

    int fd = open(swap_path, O_WRONLY); // O_WRONLY = Write Only
    if (fd < 0)
    {
        log_error(logger, "No se pudo abrir el archivo de swap: %s", swap_path);
        list_destroy_and_destroy_elements(datos_escritura, free);
        return;
    }
    
    off_t offset = (off_t)(*num_bloque)* tamanio_bloque; // Calcula el offset, es decir, la posicion del archivo donde inicia la escritura
    ssize_t escritos = pwrite(fd, contenido, tamanio_bloque, offset);
    if (escritos != tamanio_bloque)
    {
        log_error(logger, "Escritura incompleta en bloque %d: %zd/%d bytes", *num_bloque, escritos, tamanio_bloque);
        list_destroy_and_destroy_elements(datos_escritura, free);
        close(fd);
        return;
    }
    log_debug(logger, "## Bloque %d escrito correctamente", *num_bloque);

    t_paquete *respuesta = crear_paquete(ESCRITURA_EXITOSA);
    enviar_paquete(respuesta, conexion);
    eliminar_paquete(respuesta);

    list_destroy_and_destroy_elements(datos_escritura, free);
    close(fd);
}

void leer_bloque(int conexion)
{
    t_list *datos_lectura = recibir_paquete(conexion);
    int *num_bloque = list_get(datos_lectura, 0);

    log_info(logger, "## Lectura del bloque: %d", *num_bloque);

    int fd = open(swap_path, O_RDONLY); // O_RDONLY = Read Only
    if (fd < 0)
    {
        log_error(logger, "No se pudo abrir el archivo de swap: %s", swap_path);
        list_destroy_and_destroy_elements(datos_lectura, free);
        return;
    }
    
    off_t offset = (off_t)(*num_bloque) * tamanio_bloque;
    
    void *contenido_leido = malloc(tamanio_bloque);
    
    ssize_t leidos = pread(fd, contenido_leido, tamanio_bloque, offset);
    if (leidos != tamanio_bloque)
    {
        log_error(logger, "Lectura incompleta en bloque %d: %zd/%d bytes", *num_bloque, leidos, tamanio_bloque);
        free(contenido_leido);
        close(fd);
        list_destroy_and_destroy_elements(datos_lectura, free);
        return;
    }
    log_debug(logger, "## Bloque %d leido correctamente", *num_bloque);

    t_paquete *respuesta = crear_paquete(LECTURA_EXITOSA);
    agregar_a_paquete(respuesta, contenido_leido, tamanio_bloque);
    enviar_paquete(respuesta, conexion);
    eliminar_paquete(respuesta);

    free(contenido_leido);
    close(fd);
    list_destroy_and_destroy_elements(datos_lectura, free);
}

void recibirOperaciones(int conexion)
{
    while (1)
    {
        op_code cod_op = recibir_operacion(conexion);

        switch (cod_op)
        {
        case ESCRIBIR_BLOQUE:
            escribir_bloque(conexion);
            break;
        case LEER_BLOQUE:
            leer_bloque(conexion);
            break;
        default:
            break;
        }
    }
}

int main(int argc, char *argv[]) {
    
    error_argumentos(argc, 1);

    t_config *config;
    char *archivo_config = argv[1];

	config = procesar_config(archivo_config);
	t_log_level log_level = procesar_log_level(config);

    swap_path = config_get_string_value(config, "SWAP_FILE_PATH");
    tamanio_bloque = config_get_int_value(config, "BLOCK_SIZE");
    tamanio_total = config_get_int_value(config, "SWAP_FILE_SIZE");

    logger = iniciar_logger("swap.log", "SWAP", log_level);

    
    int fd_swap = open(swap_path, O_CREAT | O_RDWR, 0666); // O_CREAT: lo crea si no existe. O_RDWR: lectura/escritura. 0666: permisos
    if (fd_swap == -1) {
        log_error(logger, "No se pudo crear el archivo SWAP físico");
        abort();
    }
    ftruncate(fd_swap, tamanio_total);

    int conexion_kernel_memory = conectarConModulo("IP_KERNEL_MEMORY", "PUERTO_KERNEL_MEMORY", config);
    log_info(logger, "## Conectado a Kernel Memory");

    handshake(tamanio_bloque, tamanio_total, conexion_kernel_memory);

    recibirOperaciones(conexion_kernel_memory);

    liberar_conexion(conexion_kernel_memory);
    log_destroy(logger);
    config_destroy(config);
    close(fd_swap);

    return 0;
}