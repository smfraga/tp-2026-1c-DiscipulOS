// SWAP - golsho y shirly

#include "swap.h"

int main(int argc, char *argv[])
{

    error_argumentos(argc, 1);

    t_config *config;
    char *archivo_config = argv[1];

    config = procesar_config(archivo_config);
    t_log_level log_level = procesar_log_level(config);

    swap_path = config_get_string_value(config, "SWAP_FILE_PATH");
    tamanio_bloque = config_get_int_value(config, "BLOCK_SIZE");
    tamanio_total = config_get_int_value(config, "SWAP_FILE_SIZE");

    logger = iniciar_logger("swap.log", "SWAP", log_level);

    // Intentamos abrirlo. Si ya existe, "r+b" lo abre manteniendo los datos intactos.
    FILE *file_swap = fopen(swap_path, "r+b"); 
    if (file_swap == NULL)
    {
        log_warning(logger, "El archivo SWAP no existía. Creándolo en: %s", swap_path);
        // Si "r+b" falló, significa que no existe. "w+b" lo crea desde cero.
        file_swap = fopen(swap_path, "w+b"); 
        
        if (file_swap == NULL)
        {
            log_warning(logger, "Error fatal: No se pudo crear el archivo SWAP en: %s", swap_path);
            abort();
        }
    }
    // Con el archivo abierto o creado, ftruncate le da el tamaño configurado
    ftruncate(fileno(file_swap), tamanio_total);

    int conexion_kernel_memory = conectar_con_modulo("IP_KERNEL_MEMORY", "PUERTO_KERNEL_MEMORY", config);
    log_info(logger, "## Conectado a Kernel Memory");

    handshake(tamanio_bloque, tamanio_total, conexion_kernel_memory);

    recibirOperaciones(conexion_kernel_memory);

    liberar_conexion(conexion_kernel_memory);
    log_destroy(logger);
    config_destroy(config);
    fclose(file_swap);

    return 0;
}

void handshake(int tamanio_bloque, int tamanio_total, int conexion)
{
    t_paquete *paquete = crear_paquete(HANDSHAKE_SWAP);
    agregar_a_paquete(paquete, &tamanio_bloque, sizeof(int));
    agregar_a_paquete(paquete, &tamanio_total, sizeof(int));
    enviar_paquete(paquete, conexion);
    eliminar_paquete(paquete);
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
            log_warning(logger, "Se desconectó Kernel Memory. Apagando módulo.");
            return;
        }
    }
}

void escribir_bloque(int conexion)
{
    t_list *paquete = recibir_paquete(conexion);

    int *num_bloque = list_get(paquete, 0);
    void *contenido = list_get(paquete, 1);

    log_info(logger, "## Escritura del bloque: %d", *num_bloque);

    FILE *file = fopen(swap_path, "r+b"); // "r+b" abre para lectura/escritura sin truncar (no borra lo que ya hay)
    if (file == NULL)
    {
        log_warning(logger, "No se pudo abrir el archivo de swap: %s", swap_path);
        list_destroy_and_destroy_elements(paquete, free);
        return;
    }

    off_t offset = (off_t)(*num_bloque) * tamanio_bloque; // Calcula el offset, es decir, la posicion del archivo donde inicia la escritura

    fseek(file, offset, SEEK_SET); // fseek mueve el cursor hasta el offset deseado

    size_t escritos = fwrite(contenido, 1, tamanio_bloque, file);
    if (escritos != tamanio_bloque)
    {
        log_warning(logger, "Escritura incompleta en bloque %d: %zu/%d bytes", *num_bloque, escritos, tamanio_bloque);
        list_destroy_and_destroy_elements(paquete, free);
        fclose(file);
        return;
    }
    log_debug(logger, "## Bloque %d escrito correctamente", *num_bloque);

    int op_code = ESCRITURA_EXITOSA;
    send(conexion, &op_code, sizeof(int), 0);

    list_destroy_and_destroy_elements(paquete, free);
    fclose(file);
}

void leer_bloque(int conexion)
{
    t_list *paquete = recibir_paquete(conexion);
    int *num_bloque = list_get(paquete, 0);

    log_info(logger, "## Lectura del bloque: %d", *num_bloque);

    FILE *file = fopen(swap_path, "rb"); // "rb" = Read Binary (solo lectura)
    if (file == NULL)
    {
        log_warning(logger, "No se pudo crear el archivo SWAP en: %s", swap_path);
        abort();
    }

    off_t offset = (off_t)(*num_bloque) * tamanio_bloque;

    fseek(file, offset, SEEK_SET); // fseek mueve el cursor hasta el offset deseado

    void *contenido_leido = malloc(tamanio_bloque);

    size_t leidos = fread(contenido_leido, 1, tamanio_bloque, file);
    if (leidos != tamanio_bloque)
    {
        log_warning(logger, "Lectura incompleta en bloque %d: %zu/%d bytes", *num_bloque, leidos, tamanio_bloque);
        free(contenido_leido);
        fclose(file);
        list_destroy_and_destroy_elements(paquete, free);
        return;
    }
    log_debug(logger, "Bloque %d leido correctamente", *num_bloque);

    t_paquete *respuesta = crear_paquete(LECTURA_EXITOSA);
    agregar_a_paquete(respuesta, contenido_leido, tamanio_bloque);
    enviar_paquete(respuesta, conexion);
    eliminar_paquete(respuesta);

    free(contenido_leido);
    fclose(file);
    list_destroy_and_destroy_elements(paquete, free);
}