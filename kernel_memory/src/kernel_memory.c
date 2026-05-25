// KERNEL MEMORY - golsho y shirly

#include "kernel_memory.h"

int conexion_ks;
int conexion_swap;
t_list *lista_procesos;
char *scripts_basepath;
t_config *config;
pthread_mutex_t mutex_lista_procesos;
t_list *lista_memory_sticks;
pthread_mutex_t mutex_memoria_fisica;
t_list *tabla_segmentos;
t_list *lista_huecos;

/*---------------------------------------------------MAIN-------------------------------------------------------------*/

int main(int argc, char *argv[])
{

	error_argumentos(argc, 1);

	pthread_mutex_init(&mutex_lista_procesos, NULL);
	pthread_mutex_init(&mutex_memoria_fisica, NULL);

	char *puerto;
	char *archivo_config = argv[1];
	lista_memory_sticks = list_create();
	lista_procesos = list_create();
	tabla_segmentos = list_create();
	lista_huecos = list_create();
	config = procesar_config(archivo_config);
	t_log_level log_level = procesar_log_level(config);

	logger = iniciar_logger("kernel_memory.log", "KERNEL_MEMORY", log_level);

	puerto = procesar_puerto(config);
	scripts_basepath = config_get_string_value(config, "SCRIPTS_BASEPATH");

	int server_fd = iniciar_servidor(puerto);

	esperar_conexiones(server_fd);

	log_destroy(logger);
	config_destroy(config);

	list_destroy_and_destroy_elements(lista_memory_sticks, free);
	list_destroy_and_destroy_elements(lista_procesos, free);
	list_destroy_and_destroy_elements(tabla_segmentos free);
	list_destroy_and_destroy_elements(lista_huecos free);

	pthread_mutex_destroy(&mutex_lista_procesos);
	pthread_mutex_destroy(&mutex_memoria_fisica);

	return 0;
}

void esperar_conexiones(int server_fd)
{
	while (1)
	{

		int *conexion = malloc(sizeof(int));
		*conexion = accept(server_fd, NULL, NULL);

		int cod_op = recibir_operacion(*conexion);

		pthread_t hilo;

		switch (cod_op)
		{
		case HANDSHAKE_CPU:
			pthread_create(&hilo, NULL, atender_cpu, conexion);
			pthread_detach(hilo);
			break;
		case HANDSHAKE_MEMORY_STICK:
			pthread_create(&hilo, NULL, atender_memory_stick, conexion);
			pthread_detach(hilo);
			break;
		case HANDSHAKE_SWAP:
			conexion_swap = *conexion;
			pthread_create(&hilo, NULL, atender_swap, NULL);
			pthread_detach(hilo);
			free(conexion);
			break;
		case HANDSHAKE_KERNEL_SCHEDULER:
			conexion_ks = *conexion;
			log_info(logger, "## Kernel Scheduler Conectado - FD del socket: %d", conexion_ks);
			pthread_create(&hilo, NULL, atender_kernel_scheduler, NULL);
			pthread_detach(hilo);
			free(conexion);
			break;
		default:
			log_error(logger, "No se recibio un handshake");
			close(*conexion);
			free(conexion);
			continue;
		}
	}
}

/*---------------------------------------------------KERNEL SCHEDULER-------------------------------------------------------------*/

void *atender_kernel_scheduler(void *arg)
{
	t_list *datos_kernel_scheduler = recibir_paquete(conexion_ks);

	int *puntero_pid0 = list_get(datos_kernel_scheduler, 0);
	int pid0 = *puntero_pid0;
	log_debug(logger, "Recibi el pid0: %d", pid0);

	list_destroy_and_destroy_elements(datos_kernel_scheduler, free);

	recibir_operaciones_ks();

	return NULL;
}

void recibir_operaciones_ks()
{
	while (1)
	{
		int cod_op = recibir_operacion(conexion_ks);

		switch (cod_op)
		{
		case CREAR_PROCESO:
			crear_proceso();
			break;

		case CONSULTA_ESPACIO_MEMORIA:
			responder_espacio_memoria();
			break;

		case SOLICITUD_LECTURA_MEMORIA:
			responder_lectura_memoria();
			break;

		case SOLICITUD_ESCRITURA_MEMORIA:
			responder_escritura_memoria();
			break;

		case SOLICITUD_MEM_ALLOC:
			responder_mem_alloc();
			break;

		default:
			log_error(logger, "KS se ha desconectado");
			close(conexion_ks);
			return;
		}
	}
}

void crear_proceso()
{
	t_list *paquete = recibir_paquete(conexion_ks);

	int *puntero_pid = list_get(paquete, 0);
	int pid_recibido = *puntero_pid;
	char *nombre_archivo = list_get(paquete, 1);

	t_proceso *nuevo_proceso = malloc(sizeof(t_proceso));

	nuevo_proceso->pid = pid_recibido;

	inicializar_contexto(&(nuevo_proceso->contexto));

	char *base_path = config_get_string_value(config, "SCRIPTS_BASEPATH");
	char *ruta_completa = string_from_format("%s/%s", base_path, nombre_archivo);

	nuevo_proceso->instrucciones = cargar_instrucciones(ruta_completa);

	log_info(logger, "## PID: %d - Proceso Creado", pid_recibido);

	pthread_mutex_lock(&mutex_lista_procesos);
	list_add(lista_procesos, nuevo_proceso);
	pthread_mutex_unlock(&mutex_lista_procesos);

	t_paquete *nuevo_paquete = crear_paquete(RESPUESTA_CREAR_PROCESO);
	agregar_a_paquete(nuevo_paquete, puntero_pid, sizeof(int));
	enviar_paquete(nuevo_paquete, conexion_ks);

	free(ruta_completa);
	list_destroy_and_destroy_elements(paquete, free);
	eliminar_paquete(nuevo_paquete);
}

void inicializar_contexto(t_contexto_ejecucion *contexto)
{
	contexto->segmentos = list_create();

	contexto->registros.pc = 0;
	contexto->registros.ax = 0;
	contexto->registros.bx = 0;
	contexto->registros.cx = 0;
	contexto->registros.dx = 0;
	contexto->registros.eax = 0;
	contexto->registros.ebx = 0;
	contexto->registros.ecx = 0;
	contexto->registros.edx = 0;
	contexto->registros.si = 0;
	contexto->registros.di = 0;
}

t_list *cargar_instrucciones(char *ruta_completa)
{

	FILE *archivo = fopen(ruta_completa, "r");
	if (archivo == NULL)
	{
		log_error(logger, "No se pudo abrir el archivo %s", ruta_completa);
		return NULL;
	}

	char buffer[256];

	t_list *instrucciones = list_create();

	while (fgets(buffer, sizeof(buffer), archivo) != NULL)
	{
		buffer[strcspn(buffer, "\n")] = '\0';
		list_add(instrucciones, strdup(buffer));
	}

	fclose(archivo);
	return instrucciones;
}

void responder_espacio_memoria()
{
	t_list *paquete = recibir_paquete(conexion_ks);

	int *puntero_espacio_memoria = list_get(paquete, 0);
	int espacio_memoria = *puntero_espacio_memoria;

	int mock = obtener_espacio_memoria(espacio_memoria);

	t_paquete *nuevo_paquete = crear_paquete(RESPUESTA_ESPACIO_MEMORIA);
	agregar_a_paquete(nuevo_paquete, &mock, sizeof(int));
	enviar_paquete(nuevo_paquete, conexion_ks);

	eliminar_paquete(nuevo_paquete);
	list_destroy_and_destroy_elements(paquete, free);
}

int obtener_espacio_memoria(int espacio_memoria)
{
	return INT_MAX; // Mock
}

void responder_lectura_memoria()
{
	t_list *paquete = recibir_paquete(conexion_ks);
	int *puntero_direccion_fisica = list_get(paquete, 0);
	int direccion_fisica = *puntero_direccion_fisica;
	int *puntero_tamanio = list_get(paquete, 1);
	int tamanio = *puntero_tamanio;

	char *contenido = leer_contenido(direccion_fisica, tamanio);

	t_paquete *nuevo_paquete = crear_paquete(RESPUESTA_LECTURA_MEMORIA);
	agregar_a_paquete(nuevo_paquete, contenido, tamanio);
	enviar_paquete(nuevo_paquete, conexion_ks);

	list_destroy_and_destroy_elements(paquete, free);
	eliminar_paquete(nuevo_paquete);
	free(contenido);
}

char *leer_contenido(int direccion_fisica, int tamanio)
{
	// TODO: implementar (aca le mandamos la operacion leer al ms)
	char *contenido = malloc(tamanio);
	memset(contenido, 'A', tamanio);
	return contenido;
}

void responder_escritura_memoria()
{
	t_list *paquete = recibir_paquete(conexion_ks);
	int *puntero_direccion_fisica = list_get(paquete, 0);
	int direccion_fisica = *puntero_direccion_fisica;
	int *puntero_tamanio = list_get(paquete, 1);
	int tamanio = *puntero_tamanio;
	char *datos = list_get(paquete, 2);

	bool pudo_escribir = escribir_contenido(direccion_fisica, tamanio, datos);

	t_paquete *nuevo_paquete = crear_paquete(CONFIRMACION_ESCRITURA);
	agregar_a_paquete(nuevo_paquete, &pudo_escribir, sizeof(bool));
	enviar_paquete(nuevo_paquete, conexion_ks);

	eliminar_paquete(nuevo_paquete);
	list_destroy_and_destroy_elements(paquete, free);
}

bool escribir_contenido(int direccion_fisica, int tamanio, char *datos)
{
	// TODO: implementar (aca le mandamos la operacion de escribir al ms)
	return true;
}

void responder_mem_alloc()
{
	t_list *paquete = recibir_paquete(conexion_ks);
	int *puntero_pid = list_get(paquete, 0);
	int pid = *puntero_pid;
	int *puntero_id = list_get(paquete, 1);
	int id = *puntero_id;
	int *puntero_tamanio = list_get(paquete, 2);
	int tamanio = *puntero_tamanio;

	int base = obtener_hueco_libre(tamanio);

	crear_segmento(base, id, tamanio);

	t_paquete *nuevo_paquete = crear_paquete(RESPUESTA_MEM_ALLOC);
	// TODO: implementar que mensaje mandarle al KS
	enviar_paquete(nuevo_paquete, conexion_ks);

	eliminar_paquete(nuevo_paquete);
	list_destroy_and_destroy_elements(paquete, free);
}

int obtener_hueco_libre(int tamanio)
{
	t_list *huecos_suficientes = list_create(); // TODO: filtrar la lista de huecos segun el tamanio
	if (list_is_empty(huecos_suficientes)) {
		compactar();
	}
	t_hueco *hueco_elegido = implementar_algoritmo_seleccion_hueco(huecos_suficientes);
	return hueco_elegido->base;
}

void compactar() {
	// TODO: implementar
}

t_hueco *implementar_algoritmo_seleccion_hueco(t_list *huecos) {
	// TODO: implementar
	return list_create();
}

void crear_segmento(int base, int id, int limite)
{
	t_segmento *nuevo_segmento = malloc(sizeof(t_segmento));
	nuevo_segmento->base = base;
	nuevo_segmento->id = id;
	nuevo_segmento->limite = limite;
	nuevo_segmento->esta_en_swap = false;

	list_add(tabla_segmentos, nuevo_segmento);
}

/*---------------------------------------------------CPU-------------------------------------------------------------*/

void *atender_cpu(void *conexion)
{
	int conex_cpu = *(int *)conexion;

	t_list *datos_cpu = recibir_paquete(conex_cpu);

	int *puntero_id = list_get(datos_cpu, 0);
	int id = *puntero_id;

	conexion_cpu *cpu = malloc(sizeof(conexion_cpu));
	cpu->conexion = conex_cpu;
	cpu->id = id;

	log_info(logger, "## CPU %d Conectada", id);

	uint32_t tamanio_maximo_segmento = config_get_int_value(config, "SEGMENT_MAX_SIZE");
	t_paquete *paquete = crear_paquete(TAM_MAX_SEGMENTO);
	agregar_a_paquete(paquete, &tamanio_maximo_segmento, sizeof(uint32_t));
	enviar_paquete(paquete, conex_cpu);
	eliminar_paquete(paquete);

	list_destroy_and_destroy_elements(datos_cpu, free);
	free(conexion);

	recibir_operaciones_cpu(conex_cpu);

	return NULL;
}

void recibir_operaciones_cpu(int conexion)
{
	while (1)
	{
		int cod_op = recibir_operacion(conexion);

		switch (cod_op)
		{
		case SOLICITUD_CONTEXTO_EJECUCION:
			responder_contexto_ejecucion(conexion);
			break;

		case ACTUALIZAR_CONTEXTO_EJECUCION:
			actualizar_contexto_ejecucion(conexion);
			break;

		case SOLICITUD_INSTRUCCION:
			responder_instruccion(conexion);
			break;

		default:
			log_error(logger, "CPU se ha desconectado");
			close(conexion);
			return;
		}
	}
}

void responder_contexto_ejecucion(int conexion)
{
	t_list *paquete = recibir_paquete(conexion);

	int *puntero_pid = list_get(paquete, 0);
	int pid = *puntero_pid;

	list_destroy_and_destroy_elements(paquete, free);

	t_contexto_ejecucion contexto = obtener_contexto_ejecucion(pid);

	t_paquete *nuevo_paquete = crear_paquete(RESPUESTA_CONTEXTO_EJECUCION);
	agregar_a_paquete(nuevo_paquete, &(contexto), sizeof(t_contexto_ejecucion));
	enviar_paquete(nuevo_paquete, conexion);

	eliminar_paquete(nuevo_paquete);
}

t_contexto_ejecucion obtener_contexto_ejecucion(int pid)
{
	t_proceso *proceso = buscar_proceso(pid);
	return proceso->contexto;
}

void actualizar_contexto_ejecucion(int conexion)
{
	t_list *paquete = recibir_paquete(conexion);
	int *puntero_pid = list_get(paquete, 0);
	int pid = *puntero_pid;
	t_registros *registros = list_get(paquete, 1);

	actualizar_registros(pid, registros);
	list_destroy_and_destroy_elements(paquete, free);
}

void actualizar_registros(int pid, t_registros *registros_actualizados)
{
	t_proceso *proceso = buscar_proceso(pid);
	if (proceso == NULL)
	{
		log_error(logger, "Intento de acceso a PID %d inexistente", pid);
		return;
	}
	proceso->contexto.registros = *registros_actualizados;
}

void responder_instruccion(int conexion)
{
	t_list *paquete = recibir_paquete(conexion);
	int *puntero_pid = list_get(paquete, 0);
	int pid = *puntero_pid;
	uint32_t *puntero_pc = (uint32_t *)list_get(paquete, 1);
	uint32_t pc = *puntero_pc;

	char *instruccion = obtener_instruccion(pid, pc);

	t_paquete *nuevo_paquete = crear_paquete(RESPUESTA_INSTRUCCION);
	agregar_a_paquete(nuevo_paquete, instruccion, strlen(instruccion) + 1);
	enviar_paquete(nuevo_paquete, conexion);

	eliminar_paquete(nuevo_paquete);
	list_destroy_and_destroy_elements(paquete, free);
}

t_proceso *buscar_proceso(int pid)
{
	pthread_mutex_lock(&mutex_lista_procesos);
	for (int i = 0; i < list_size(lista_procesos); i++)
	{
		t_proceso *proceso = list_get(lista_procesos, i);
		if (proceso->pid == pid)
		{
			pthread_mutex_unlock(&mutex_lista_procesos);
			return proceso;
		}
	}
	log_error(logger, "Proceso PID: %d no encontrado", pid);
	pthread_mutex_unlock(&mutex_lista_procesos);
	return NULL;
}

char *obtener_instruccion(int pid, uint32_t pc)
{
	t_proceso *proceso = buscar_proceso(pid);
	if (proceso == NULL)
	{
		log_error(logger, "Intento de acceso a PID %d inexistente", pid);
		return "";
	}
	t_list *intrucciones = proceso->instrucciones;
	char *instruccion = list_get(intrucciones, (int)pc);
	log_info(logger, "## PID: %d - Obtener instrucción: %d - Instrucción: %s", pid, pc, instruccion);
	return instruccion;
}

/*---------------------------------------------------MEMORY STICK-------------------------------------------------------------*/

void *atender_memory_stick(void *conexion)
{
	int conex_ms = *(int *)conexion;

	t_list *datos_memory_stick = recibir_paquete(conex_ms);

	int *puntero_tamanio = list_get(datos_memory_stick, 0);
	int tamanio = *puntero_tamanio;

	t_memory_stick *ms = malloc(sizeof(t_memory_stick));
	ms->tamanio = tamanio;

	pthread_mutex_lock(&mutex_memoria_fisica);

	ms->direccion_fisica = obtener_direccion_fisica;

	actualizar_hueco(ms->direccion_fisica, tamanio);

	list_add(lista_memory_sticks, ms);

	pthread_mutex_unlock(&mutex_memoria_fisica);

	log_info(logger, "## Memory Stick de %d bytes Conectada", tamanio);

	list_destroy_and_destroy_elements(datos_memory_stick, free);
	free(conexion);

	recibir_operaciones_ms(conex_ms);

	return NULL;
}

void actualizar_hueco(int base_nuevo_ms, int tamanio_nuevo_ms)
{
	if (list_is_empty(lista_huecos))
	{
		t_hueco *primer_hueco = malloc(sizeof(t_hueco));
		primer_hueco->base = base_nuevo_ms;
		primer_hueco->tamanio = tamanio_nuevo_ms;
		list_add(lista_huecos, primer_hueco);
		return;
	}

	t_hueco *ultimo_hueco = list_get(lista_huecos, list_size(lista_huecos) - 1);

	if (ultimo_hueco->base + ultimo_hueco->tamanio == base_nuevo_ms)
	{
		ultimo_hueco->tamanio += tamanio_nuevo_ms;
	}
	else
	{
		t_hueco *nuevo_hueco = malloc(sizeof(t_hueco));
		nuevo_hueco->base = base_nuevo_ms;
		nuevo_hueco->tamanio = tamanio_nuevo_ms;
		list_add(lista_huecos, nuevo_hueco);
	}
}

int obtener_direccion_fisica()
{
	if (list_is_empty(lista_memory_sticks))
	{
		return 0;
	}
	else
	{
		t_memory_stick *ultimo_memory_stick = list_get(lista_memory_sticks, list_size(lista_memory_sticks) - 1);
		return ultimo_memory_stick->direccion_fisica + ultimo_memory_stick->tamanio;
	}
}

void recibir_operaciones_ms(int conexion)
{
	while (1)
	{
		int cod_op = recibir_operacion(conexion);

		switch (cod_op)
		{
		default:
			log_error(logger, "MS se ha desconectado");
			close(conexion);
			return;
		}
	}
}

/*---------------------------------------------------SWAP-------------------------------------------------------------*/

void *atender_swap(void *arg)
{
	t_list *datos_swap = recibir_paquete(conexion_swap);

	int *puntero_tamanio_bloque = list_get(datos_swap, 0);
	int tamanio_bloque = *puntero_tamanio_bloque;
	log_debug(logger, "Tamanio bloque del swap: %d", tamanio_bloque);

	int *puntero_tamanio_total = list_get(datos_swap, 1);
	int tamanio_total = *puntero_tamanio_total;
	log_debug(logger, "Tamanio total del swap: %d", tamanio_total);

	list_destroy_and_destroy_elements(datos_swap, free);

	recibir_operaciones_swap();

	return NULL;
}

void recibir_operaciones_swap()
{
	while (1)
	{
		int cod_op = recibir_operacion(conexion_swap);

		switch (cod_op)
		{
		case ESCRITURA_EXITOSA:
			// TODO: implementar
			break;

		case LECTURA_EXITOSA:
			// TODO: implementar
			break;

		default:
			log_error(logger, "SWAP se ha desconectado");
			close(conexion_swap);
			return;
		}
	}
}