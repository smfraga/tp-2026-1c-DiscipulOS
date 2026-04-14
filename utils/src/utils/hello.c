#define _GNU_SOURCE

#include <utils/hello.h>

t_log *logger;

void saludar(char *quien)
{
    printf("Hola desde %s!!\n", quien);
}

/*---------------------------------------------------SERVIDOR------------------------------------------------------------*/

int iniciar_servidor(char *puerto)
{
    int socket_servidor;
    struct addrinfo hints, *servinfo;

    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;

    getaddrinfo(NULL, puerto, &hints, &servinfo);

    socket_servidor = socket(servinfo->ai_family,
                             servinfo->ai_socktype,
                             servinfo->ai_protocol);

    setsockopt(socket_servidor, SOL_SOCKET, SO_REUSEPORT, &(int){1}, sizeof(int));

    bind(socket_servidor, servinfo->ai_addr, servinfo->ai_addrlen);

    listen(socket_servidor, SOMAXCONN);

    freeaddrinfo(servinfo);
    log_debug(logger, "Servidor levantado para escuchar clientes");

    return socket_servidor;
}

int esperar_cliente(int socket_servidor)
{
    int socket_cliente = accept(socket_servidor, NULL, NULL);
    return socket_cliente;
}

int recibir_operacion(int socket_cliente)
{
    int cod_op;
    if (recv(socket_cliente, &cod_op, sizeof(int), MSG_WAITALL) > 0)
        return cod_op;
    else
    {
        close(socket_cliente);
        return -1;
    }
}

void *recibir_buffer(int *size, int socket_cliente)
{
    void *buffer;
    recv(socket_cliente, size, sizeof(int), MSG_WAITALL);
    buffer = malloc(*size);
    recv(socket_cliente, buffer, *size, MSG_WAITALL);
    return buffer;
}

char *recibir_mensaje(int socket_cliente)
{
    int size;
    char *buffer = recibir_buffer(&size, socket_cliente);
    return buffer;
}

t_list *recibir_paquete(int socket_cliente)
{
    int size;
    int desplazamiento = 0;
    void *buffer;
    t_list *valores = list_create();
    int tamanio;

    buffer = recibir_buffer(&size, socket_cliente);
    while (desplazamiento < size)
    {
        memcpy(&tamanio, buffer + desplazamiento, sizeof(int));
        desplazamiento += sizeof(int);
        char *valor = malloc(tamanio);
        memcpy(valor, buffer + desplazamiento, tamanio);
        desplazamiento += tamanio;
        list_add(valores, valor);
    }
    free(buffer);
    return valores;
}

void iterator(char *value)
{
    log_debug(logger, "%s", value);
}

void recibirOperaciones(int cliente_fd, modulo_code id)
{
    // t_list *lista; <-- warning a corregir
    while (1)
    {
        int cod_op = recibir_operacion(cliente_fd);
        switch (cod_op)
        {
        case MENSAJE:
            char *mensaje = recibir_mensaje(cliente_fd);
            free(mensaje);
            break;
        case PAQUETE:
            recibir_paquete(cliente_fd);
            break;
        case -1:
            char* modulo = obtener_nombre_modulo(id);
            log_debug(logger, "Se desconectó %s", modulo);
            return;
        default:
            log_warning(logger, "Operacion desconocida");
            return;
        }
    }
}

/*---------------------------------------------------CLIENTE-------------------------------------------------------------*/

void *serializar_paquete(t_paquete *paquete, int bytes)
{
    void *magic = malloc(bytes);
    int desplazamiento = 0;

    memcpy(magic + desplazamiento, &(paquete->codigo_operacion), sizeof(int));
    desplazamiento += sizeof(int);
    memcpy(magic + desplazamiento, &(paquete->buffer->size), sizeof(int));
    desplazamiento += sizeof(int);
    memcpy(magic + desplazamiento, paquete->buffer->stream, paquete->buffer->size);
    desplazamiento += paquete->buffer->size;

    return magic;
}

int crear_conexion(char *ip, char *puerto)
{
    struct addrinfo hints;
    struct addrinfo *server_info;

    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;

    getaddrinfo(ip, puerto, &hints, &server_info);

    int socket_cliente = socket(server_info->ai_family,
                                server_info->ai_socktype,
                                server_info->ai_protocol);

    connect(socket_cliente, server_info->ai_addr, server_info->ai_addrlen);

    freeaddrinfo(server_info);

    return socket_cliente;
}

void enviar_mensaje(char *mensaje, int socket_cliente)
{
    t_paquete *paquete = malloc(sizeof(t_paquete));

    paquete->codigo_operacion = MENSAJE;
    paquete->buffer = malloc(sizeof(t_buffer));
    paquete->buffer->size = strlen(mensaje) + 1;
    paquete->buffer->stream = malloc(paquete->buffer->size);
    memcpy(paquete->buffer->stream, mensaje, paquete->buffer->size);

    int bytes = paquete->buffer->size + 2 * sizeof(int);

    void *a_enviar = serializar_paquete(paquete, bytes);

    send(socket_cliente, a_enviar, bytes, 0);

    free(a_enviar);
    eliminar_paquete(paquete);
}

void crear_buffer(t_paquete *paquete)
{
    paquete->buffer = malloc(sizeof(t_buffer));
    paquete->buffer->size = 0;
    paquete->buffer->stream = NULL;
}

t_paquete *crear_paquete(void)
{
    t_paquete *paquete = malloc(sizeof(t_paquete));
    paquete->codigo_operacion = PAQUETE;
    crear_buffer(paquete);
    return paquete;
}

void agregar_a_paquete(t_paquete *paquete, void *valor, int tamanio)
{
    paquete->buffer->stream = realloc(paquete->buffer->stream, paquete->buffer->size + tamanio + sizeof(int));

    memcpy(paquete->buffer->stream + paquete->buffer->size, &tamanio, sizeof(int));
    memcpy(paquete->buffer->stream + paquete->buffer->size + sizeof(int), valor, tamanio);

    paquete->buffer->size += tamanio + sizeof(int);
}

void enviar_paquete(t_paquete *paquete, int socket_cliente)
{
    int bytes = paquete->buffer->size + 2 * sizeof(int);
    void *a_enviar = serializar_paquete(paquete, bytes);

    send(socket_cliente, a_enviar, bytes, 0);

    free(a_enviar);
}

void eliminar_paquete(t_paquete *paquete)
{
    free(paquete->buffer->stream);
    free(paquete->buffer);
    free(paquete);
}

void liberar_conexion(int socket_cliente)
{
    close(socket_cliente);
}

void paquete(int conexion, modulo_code id, char *valor)
{
    t_paquete *paquete = crear_paquete();

    agregar_a_paquete(paquete, &id, sizeof(modulo_code));
    agregar_a_paquete(paquete, valor, strlen(valor) + 1);

    enviar_paquete(paquete, conexion);

    eliminar_paquete(paquete);
}

void terminar_programa(int conexion, t_log *logger, t_config *config)
{
    log_destroy(logger);
    config_destroy(config);
    liberar_conexion(conexion);
}

int conectarConModulo(char* configIp, char* configPuerto, t_config* config, modulo_code modulo) {
	
	char* ip = config_get_string_value(config,configIp);	
	char* puerto = config_get_string_value(config,configPuerto);
    
	int nueva_conexion = crear_conexion(ip, puerto);
	char modulo_string[10];
    sprintf(modulo_string, "%d", modulo);
    enviar_mensaje(modulo_string, nueva_conexion);

	return nueva_conexion;
} 

// funciones extra

t_log *iniciar_logger(char *archivo_log, char *nombre_modulo, t_log_level level)
{
    t_log *nuevo_logger;

    nuevo_logger = log_create(archivo_log, nombre_modulo, true, level);

    return nuevo_logger;
}

t_config *iniciar_config(char *nombre_config)
{
    t_config *nuevo_config;

    nuevo_config = config_create(nombre_config);

    return nuevo_config;
}

void leer_consola(t_log *logger)
{
    char *leido;

    leido = readline("> ");

    while (leido != NULL && strcmp(leido, "") != 0)
    {
        log_debug(logger, "%s", leido);
        free(leido);

        leido = readline("> ");
    }

    free(leido);
}

char* obtener_nombre_modulo(modulo_code id) {
    switch(id) {
        case KERNEL_MEMORY: return "KERNEL_MEMORY";
        case KERNEL_SCHEDULER: return "KERNEL_SCHEDULER";
        case CPU: return "CPU";
        case IO: return "IO";
        case MEMORY_STICK: return "MEMORY_STICK";
        case SWAP: return "SWAP";
        default: return "DESCONOCIDO";
    }
}
