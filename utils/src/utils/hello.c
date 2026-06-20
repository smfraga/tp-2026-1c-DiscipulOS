#define _GNU_SOURCE

#include <utils/hello.h>

t_log *logger;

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

char* procesar_puerto(t_config* config) {
    char* puerto = config_get_string_value(config, "PUERTO_SERVIDOR");
    if (puerto == NULL)
    {
	    log_error(logger, "Falta el puerto del servidor en el config");
	    abort();
    }
    return puerto;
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

t_paquete *crear_paquete(op_code codigo)
{
    t_paquete *paquete = malloc(sizeof(t_paquete));
    paquete->codigo_operacion = codigo;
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

int conectar_con_modulo(char* configIp, char* configPuerto, t_config* config) {
	
	char* ip = config_get_string_value(config,configIp);	
	char* puerto = config_get_string_value(config,configPuerto);
	int nueva_conexion = crear_conexion(ip, puerto);

	return nueva_conexion;
} 

/*---------------------------------------------------EXTRA-------------------------------------------------------------*/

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

void error_argumentos(int argc, int cant_argumentos) {
    if(argc < cant_argumentos + 1) {
        printf("Faltan argumentos \n");
        abort();
    }
}

void error_config(t_config *config) {
    if (config == NULL)
	{
		printf("No se pudo encontrar el config \n");
		abort();
	}
}

void error_log_level(char* nivel_str) {
	if (nivel_str == NULL) {
        printf("ERROR: No se encontro LOG_LEVEL en el archivo config.\n");
        abort();
	}
}

t_config* procesar_config(char *archivo_config) {
    t_config *config  = iniciar_config(archivo_config);
	error_config(config);
	return config;
}

t_log_level procesar_log_level(t_config* config) {
    char* nivel_str = config_get_string_value(config, "LOG_LEVEL");
    error_log_level(nivel_str);
    t_log_level log_level = log_level_from_string(nivel_str);
    return log_level;
}

/*-------------------------------- MEMORY STICK I/O ----------------------------------*/

void *pedir_lectura_memory_stick(int socket_ms, int direccion_fisica, int tamanio)
{
	t_paquete *paquete = crear_paquete(SOLICITUD_LECTURA_MEMORIA);
	agregar_a_paquete(paquete, &direccion_fisica, sizeof(int));
	agregar_a_paquete(paquete, &tamanio, sizeof(int));
	enviar_paquete(paquete, socket_ms);
	eliminar_paquete(paquete);

	int cod_op = recibir_operacion(socket_ms);
	if (cod_op == CONFIRMACION_LECTURA)
	{
		t_list *paquete_recibido = recibir_paquete(socket_ms);
		char *contenido_recibido = (char *)list_get(paquete_recibido, 0);
		int tamanio_recibido = *(int *)list_get(paquete_recibido, 1);
		
		char *contenido = malloc(tamanio_recibido);
		memcpy(contenido, contenido_recibido, tamanio_recibido);
		
		list_destroy_and_destroy_elements(paquete_recibido, free);
		return contenido;
	}
	else
	{
		log_error(logger, "Error al recibir respuesta de lectura de Memory Stick. OpCode recibido: %d", cod_op);
		return NULL;
	}
}

bool pedir_escritura_memory_stick(int socket_ms, int direccion_fisica, int tamanio, void *contenido)
{
	t_paquete *paquete = crear_paquete(SOLICITUD_ESCRITURA_MEMORIA);
	agregar_a_paquete(paquete, &direccion_fisica, sizeof(int));
	agregar_a_paquete(paquete, &tamanio, sizeof(int));
	agregar_a_paquete(paquete, contenido, tamanio);
	enviar_paquete(paquete, socket_ms);
	eliminar_paquete(paquete);

	int cod_op = recibir_operacion(socket_ms);
	if (cod_op == CONFIRMACION_ESCRITURA)
	{
		return true;
	}
	else
	{
		log_error(logger, "Error al recibir respuesta de escritura de Memory Stick. OpCode recibido: %d", cod_op);
		return false;
	}
}