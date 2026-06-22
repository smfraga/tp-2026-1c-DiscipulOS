// MEMORY STICK - fragui

#include "memory_stick.h"

int main(int argc, char *argv[])
{

	error_argumentos(argc, 2);

	char *puerto;
	char *ip;
	char *archivo_config = argv[1];
	tamanio_memoria = atoi(argv[2]);

	config = procesar_config(archivo_config);
	t_log_level log_level = procesar_log_level(config);

	logger = iniciar_logger("memory_stick.log", "MEMORY_STICK", log_level);

	puerto = procesar_puerto(config);
	ip = config_get_string_value(config, "IP_SERVIDOR");

	memory_delay = config_get_int_value(config, "MEMORY_DELAY");

	espacio_memoria_real = malloc(tamanio_memoria);
	// memset(espacio_memoria_real, 0, tamanio_memoria);

	pthread_mutex_init(&mutex_memoria, NULL);
	lista_sockets = list_create();

	int server_fd = iniciar_servidor(puerto);

	conexion_kernel_memory = conectar_con_modulo("IP_KERNEL_MEMORY", "PUERTO_KERNEL_MEMORY", config);
	log_info(logger, "## Conectado a Kernel Memory");

	handshake(ip, puerto);

	t_args_conexion *args_km = malloc(sizeof(t_args_conexion));
    args_km->socket = conexion_kernel_memory;
    strcpy(args_km->origen, "KERNEL_MEMORY");

    pthread_t hilo_kernel_memory;
    pthread_create(&hilo_kernel_memory, NULL, atender_peticiones, args_km);
    pthread_detach(hilo_kernel_memory);
	// liberar_conexion(conexion_kernel_memory);

	esperar_conexiones(server_fd);

	pthread_mutex_destroy(&mutex_memoria);
	log_destroy(logger);
	config_destroy(config);
	free(espacio_memoria_real);
	list_destroy(lista_sockets);

	return 0;
}

bool direccion_es_valida(uint32_t desplazamiento, uint32_t tamanio)
{
	return (desplazamiento + tamanio <= tamanio_memoria);
}

void procesar_lectura(int conexion, char *origen)
{
	t_list *paquete_lectura = recibir_paquete(conexion);
	int desplazamiento = *(int *)list_get(paquete_lectura, 0);
	int tamanio_a_leer = *(int *)list_get(paquete_lectura, 1);

	log_debug(logger, "[%s] Petición de lectura: %d bytes desde la dirección física %d", origen, tamanio_a_leer, desplazamiento);

	if (!direccion_es_valida(desplazamiento, tamanio_a_leer))
	{
		log_error(logger, "[%s] Intento de lectura fuera de límites. Desplazamiento: %d, Tamanio: %d", origen, desplazamiento, tamanio_a_leer);
		list_destroy_and_destroy_elements(paquete_lectura, free);
		return;
	}

	usleep(memory_delay * 1000);

	void *contenido_leido = malloc(tamanio_a_leer);

	pthread_mutex_lock(&mutex_memoria);
	memcpy(contenido_leido, (char *)espacio_memoria_real + desplazamiento, (size_t)tamanio_a_leer);
	pthread_mutex_unlock(&mutex_memoria);
	log_info(logger, "## Lectura de %d bytes", tamanio_a_leer);

	t_paquete *respuesta = crear_paquete(CONFIRMACION_LECTURA);
	agregar_a_paquete(respuesta, contenido_leido, tamanio_a_leer);
	agregar_a_paquete(respuesta, &tamanio_a_leer, sizeof(int));
	enviar_paquete(respuesta, conexion);
	eliminar_paquete(respuesta);

	free(contenido_leido);
	list_destroy_and_destroy_elements(paquete_lectura, free);
}

void procesar_escritura(int conexion, char *origen)
{
	t_list *paquete_escritura = recibir_paquete(conexion);
	int desplazamiento = *(int *)list_get(paquete_escritura, 0);
	int tamanio_a_escribir = *(int *)list_get(paquete_escritura, 1);
	void *contenido_a_escribir = list_get(paquete_escritura, 2);

	log_debug(logger, "[%s] Petición de escritura: %d bytes en la dirección física %d", origen, tamanio_a_escribir, desplazamiento);

	if (!direccion_es_valida(desplazamiento, tamanio_a_escribir))
	{
		log_error(logger, "[%s] Intento de escritura fuera de límites. Desplazamiento: %d, Tamanio: %d", origen, desplazamiento, tamanio_a_escribir);
		list_destroy_and_destroy_elements(paquete_escritura, free);
		return;
	}

	usleep(memory_delay * 1000);

	pthread_mutex_lock(&mutex_memoria);
	memcpy((char *)espacio_memoria_real + desplazamiento, contenido_a_escribir, (size_t)tamanio_a_escribir);
	pthread_mutex_unlock(&mutex_memoria);
	log_info(logger, "## Escritura de %d bytes", tamanio_a_escribir);

	// t_paquete *respuesta = crear_paquete(CONFIRMACION_ESCRITURA);
	// enviar_paquete(respuesta, conexion);
	// eliminar_paquete(respuesta);

	// Codigo nuevo
	int op_code = CONFIRMACION_ESCRITURA;
	send(conexion, &op_code, sizeof(int), 0);

	list_destroy_and_destroy_elements(paquete_escritura, free);
}

void *atender_peticiones(void *arg)
{
	t_args_conexion *args = (t_args_conexion *)arg;
    int socket_cliente = args->socket;
    char origen[32];
    strcpy(origen, args->origen);
    free(args);

    while (true)
    {
        int cod_op = recibir_operacion(socket_cliente);
        if (cod_op == -1 || cod_op == 0)
        {
            log_warning(logger, "[%s] Conexión perdida. Operación recibida: %d", origen, cod_op);
            break;
        }

        switch (cod_op)
        {
        case HANDSHAKE_CPU:
            handshake_cpu(socket_cliente);
            break;
        case SOLICITUD_LECTURA_MEMORIA:
            procesar_lectura(socket_cliente, origen); // Pasamos el origen
            break;
        case SOLICITUD_ESCRITURA_MEMORIA:
            procesar_escritura(socket_cliente, origen); // Pasamos el origen
            break;
        default:
            log_warning(logger, "[%s] Operación desconocida recibida: %d", origen, cod_op);
            break;
        }
    }

    close(socket_cliente);
    return NULL;
}

void esperar_conexiones(int server_fd)
{
	while (true)
	{

		int socket_cliente = accept(server_fd, NULL, NULL);

		list_add(lista_sockets, (void *)(intptr_t)socket_cliente);

		int cod_op = recibir_operacion(socket_cliente);

		pthread_t hilo_cpu;

		switch (cod_op)
		{
		case HANDSHAKE_CPU:
			t_list *datos_cpu = recibir_paquete(socket_cliente);

			int *puntero_id = list_get(datos_cpu, 0);
			int id = *puntero_id;

			log_info(logger, "## CPU %d Conectada", id);

			list_destroy_and_destroy_elements(datos_cpu, free);
			t_args_conexion *args_cpu = malloc(sizeof(t_args_conexion));
            args_cpu->socket = socket_cliente;
            sprintf(args_cpu->origen, "CPU %d", id);

            pthread_create(&hilo_cpu, NULL, atender_peticiones, args_cpu);
            pthread_detach(hilo_cpu);
			break;
		default:
			log_error(logger, "No recibi un handshake de CPU. Operación recibida: %d", cod_op);
			return;
		}
	}
}

void handshake(char *ip, char *puerto)
{
	t_paquete *paquete = crear_paquete(HANDSHAKE_MEMORY_STICK);
	agregar_a_paquete(paquete, &tamanio_memoria, sizeof(int));

	int tamanio_ip = strlen(ip) + 1;
	agregar_a_paquete(paquete, &tamanio_ip, sizeof(int));
	agregar_a_paquete(paquete, ip, tamanio_ip);

	int tamanio_puerto = strlen(puerto) + 1;
	agregar_a_paquete(paquete, &tamanio_puerto, sizeof(int));
	agregar_a_paquete(paquete, puerto, tamanio_puerto);

	enviar_paquete(paquete, conexion_kernel_memory);
	eliminar_paquete(paquete);
}

void handshake_cpu(int conexion)
{
	t_paquete *paquete_respuesta = crear_paquete(HANDSHAKE_MEMORY_STICK);
	agregar_a_paquete(paquete_respuesta, &tamanio_memoria, sizeof(int));
	enviar_paquete(paquete_respuesta, conexion);
	eliminar_paquete(paquete_respuesta);
}