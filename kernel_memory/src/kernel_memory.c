// KERNEL MEMORY - golsho y shirly

#include "kernel_memory.h"

int conexion_ks;
int conexion_swap;
t_list *lista_procesos;
char *scripts_basepath;
char *allocation_strategy;
int tamanio_max_segmento;
t_config *config;
pthread_mutex_t mutex_lista_procesos;
t_list *lista_memory_sticks;
t_list *lista_cpus_conectadas;
pthread_mutex_t mutex_lista_cpus_conectadas;
pthread_mutex_t mutex_memoria_fisica;
t_list *lista_huecos;
t_list *tabla_segmentos;
int tamanio_bloque_swap;
int cantidad_bloques_swap;
bool *bitmap_swap;
pthread_mutex_t mutex_bitmap_swap;
sem_t sem_escritura_swap;
sem_t sem_lectura_swap;
char *buffer_lectura_swap = NULL;
t_compactacion_pendiente compactacion_pendiente = {.esta_pendiente = false};
pthread_mutex_t mutex_lectura_swap;
int instruction_delay;
int compaction_delay;

/*---------------------------------------------------MAIN-------------------------------------------------------------*/

int main(int argc, char *argv[])
{

	error_argumentos(argc, 1);

	pthread_mutex_init(&mutex_lista_cpus_conectadas, NULL);
	pthread_mutex_init(&mutex_lista_procesos, NULL);
	pthread_mutex_init(&mutex_memoria_fisica, NULL);
	pthread_mutex_init(&mutex_lectura_swap, NULL);

	sem_init(&sem_lectura_swap, 0, 0);
	sem_init(&sem_escritura_swap, 0, 0);

	char *puerto;
	char *puerto_nuevos_memory_sticks;
	char *archivo_config = argv[1];
	lista_memory_sticks = list_create();
	lista_cpus_conectadas = list_create();
	lista_procesos = list_create();
	lista_huecos = list_create();
	tabla_segmentos = list_create();
	config = procesar_config(archivo_config);
	t_log_level log_level = procesar_log_level(config);

	logger = iniciar_logger("kernel_memory.log", "KERNEL_MEMORY", log_level);

	puerto = procesar_puerto(config);
	puerto_nuevos_memory_sticks = config_get_string_value(config, "PUERTO_NUEVOS_MEMORY_STICKS");
	scripts_basepath = config_get_string_value(config, "SCRIPTS_BASEPATH");
	allocation_strategy = config_get_string_value(config, "ALLOCATION_STRATEGY");
	tamanio_max_segmento = config_get_int_value(config, "SEGMENT_MAX_SIZE");
	instruction_delay = config_get_int_value(config, "INSTRUCTION_DELAY");
	compaction_delay = config_get_int_value(config, "COMPACTION_DELAY");

	int server_fd = iniciar_servidor(puerto);
	int server_nuevos_memory_sticks_fd = iniciar_servidor(puerto_nuevos_memory_sticks);

	esperar_conexiones(server_fd, server_nuevos_memory_sticks_fd);

	log_destroy(logger);
	config_destroy(config);

	list_destroy_and_destroy_elements(lista_memory_sticks, free);
	list_destroy_and_destroy_elements(lista_cpus_conectadas, free);
	list_destroy_and_destroy_elements(lista_huecos, free);
	list_destroy_and_destroy_elements(tabla_segmentos, free);

	pthread_mutex_destroy(&mutex_lista_cpus_conectadas);
	pthread_mutex_destroy(&mutex_lista_procesos);
	pthread_mutex_destroy(&mutex_memoria_fisica);
	pthread_mutex_destroy(&mutex_bitmap_swap);

	sem_destroy(&sem_escritura_swap);
	sem_destroy(&sem_lectura_swap);

	free(bitmap_swap);
	free(buffer_lectura_swap);

	// Destruimos los procesos que quedaron activos
	list_destroy_and_destroy_elements(lista_procesos, (void *)destruir_proceso_total);

	return 0;
}

void esperar_conexiones(int server_fd, int server_nuevos_memory_sticks_fd)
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
		{
			int *conexion_ms_cpu = malloc(sizeof(int));
			*conexion_ms_cpu = accept(server_nuevos_memory_sticks_fd, NULL, NULL);
			int cod_op_ms = recibir_operacion(*conexion_ms_cpu);
			if (cod_op_ms != HANDSHAKE_CPU)
			{
				log_warning(logger, "No se recibio handshake en el canal de nuevos memory sticks");
				close(*conexion_ms_cpu);
				free(conexion_ms_cpu);
				return;
			}
			
			t_list *paquete_recibido = recibir_paquete(*conexion_ms_cpu);
			list_destroy_and_destroy_elements(paquete_recibido, free);

			pthread_mutex_lock(&mutex_lista_cpus_conectadas);
			list_add(lista_cpus_conectadas, (void *)(intptr_t)*conexion_ms_cpu);
			pthread_mutex_unlock(&mutex_lista_cpus_conectadas);
			free(conexion_ms_cpu);

			pthread_create(&hilo, NULL, atender_cpu, conexion);
			pthread_detach(hilo);
			break;
		}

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
			log_warning(logger, "No se recibio un handshake");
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

	int pid0 = *(int *)list_get(datos_kernel_scheduler, 0);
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

		case SOLICITUD_LECTURA_MEMORIA:
			responder_lectura_memoria();
			break;

		case SOLICITUD_ESCRITURA_MEMORIA:
			responder_escritura_memoria(conexion_ks);
			break;

		case SOLICITUD_MEM_ALLOC:
			responder_mem_alloc();
			break;

		case SOLICITUD_MEM_FREE:
			responder_mem_free();
			break;

		case SUSPENDER_PROCESO:
			suspender_proceso();
			break;

		case DES_SUSPENDER_PROCESO:
			des_suspender_proceso();
			break;

		case FINALIZAR_PROCESO:
			finalizar_proceso();
			break;

		case EJECUTAR_COMPACTACION:
			ejecutar_compactacion();
			break;

		default:
			log_warning(logger, "KS se ha desconectado");
			close(conexion_ks);
			return;
		}
	}
}

void crear_proceso()
{
	t_list *paquete = recibir_paquete(conexion_ks);

	int pid_recibido = *(int *)list_get(paquete, 0);
	char *nombre_archivo = list_get(paquete, 1);

	t_proceso *nuevo_proceso = malloc(sizeof(t_proceso));

	nuevo_proceso->pid = pid_recibido;
	nuevo_proceso->esta_en_swap = false;
	nuevo_proceso->tabla_swap_segmentos = list_create();

	inicializar_contexto(&(nuevo_proceso->contexto));

	char *base_path = config_get_string_value(config, "SCRIPTS_BASEPATH");
	char *ruta_completa = string_from_format("%s/%s", base_path, nombre_archivo);

	nuevo_proceso->instrucciones = cargar_instrucciones(ruta_completa);

	log_info(logger, "## PID: %d - Proceso Creado", pid_recibido);

	pthread_mutex_lock(&mutex_lista_procesos);
	list_add(lista_procesos, nuevo_proceso);
	pthread_mutex_unlock(&mutex_lista_procesos);

	t_paquete *nuevo_paquete = crear_paquete(RESPUESTA_CREAR_PROCESO);
	agregar_a_paquete(nuevo_paquete, &pid_recibido, sizeof(int));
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
		log_warning(logger, "No se pudo abrir el archivo %s", ruta_completa);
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

int obtener_memoria_proceso(int pid)
{
	int memoria_proceso = 0;

	t_proceso *proceso = obtener_proceso(pid);
	if (proceso == NULL) {
		return 0;
	}
	t_list *segmentos = proceso->contexto.segmentos;
	for (int i = 0; i < list_size(segmentos); i++)
	{
		t_segmento *segmento = (t_segmento *)list_get(segmentos, i);
		memoria_proceso += segmento->limite;
	}

	return memoria_proceso;
}

bool hay_espacio(int bytes)
{
	int espacio_memoria = 0;

	pthread_mutex_lock(&mutex_memoria_fisica);

	for (int i = 0; i < list_size(lista_huecos); i++)
	{
		t_hueco *hueco = (t_hueco *)list_get(lista_huecos, i);
		espacio_memoria += hueco->tamanio;
	}

	pthread_mutex_unlock(&mutex_memoria_fisica);

	return espacio_memoria >= bytes;
}

int traducir_direccion_logica_a_fisica(int pid, int direccion_logica, int tamanio)
{
	t_proceso *proceso = obtener_proceso(pid);
	if (proceso == NULL) {
		log_error(logger, "No se encontró el proceso %d para traducir dirección", pid);
		return -1;
	}
	t_list *segmentos = proceso->contexto.segmentos;
	int num_segmento = direccion_logica / tamanio_max_segmento;
	int desplazamiento = direccion_logica % tamanio_max_segmento;

	t_segmento *seg = buscar_segmento(segmentos, num_segmento);
	if (seg == NULL || (desplazamiento + tamanio) > seg->limite) {
		log_error(logger, "SEG_FAULT al traducir dirección lógica %d para PID %d", direccion_logica, pid);
		return -1;
	}

	return seg->base + desplazamiento;
}

void responder_lectura_memoria()
{
	t_list *paquete = recibir_paquete(conexion_ks);
	int pid = *(int *)list_get(paquete, 0);
	int direccion_logica = *(int *)list_get(paquete, 1);
	int tamanio = *(int *)list_get(paquete, 2);

	int direccion_fisica = traducir_direccion_logica_a_fisica(pid, direccion_logica, tamanio);

	char *contenido = NULL;
	if (direccion_fisica != -1) {
		pthread_mutex_lock(&mutex_memoria_fisica);
		contenido = leer_contenido(direccion_fisica, tamanio);
		pthread_mutex_unlock(&mutex_memoria_fisica);
	}

	log_info(logger, "## PID: %d - Lectura - Dir. Física: %d - Tamaño: %d", pid, direccion_fisica, tamanio);

	t_paquete *nuevo_paquete = crear_paquete(RESPUESTA_LECTURA_MEMORIA);
	agregar_a_paquete(nuevo_paquete, &pid, sizeof(int));
	if (contenido != NULL) {
		agregar_a_paquete(nuevo_paquete, contenido, tamanio);
	} else {
		char *dummy = calloc(1, tamanio);
		agregar_a_paquete(nuevo_paquete, dummy, tamanio);
		free(dummy);
	}
	enviar_paquete(nuevo_paquete, conexion_ks);

	list_destroy_and_destroy_elements(paquete, free);
	eliminar_paquete(nuevo_paquete);
	if (contenido != NULL) {
		free(contenido);
	}
}

char *leer_contenido(int direccion_fisica, int tamanio_leer)
{
	log_debug(logger, "Leyendo contenido de dir. fisica: %d y tamanio: %d", direccion_fisica, tamanio_leer);

	char *buffer_final = malloc(tamanio_leer);
	int bytes_restantes_leer = tamanio_leer;
	int dir_actual = direccion_fisica;
	int offset_buffer_final = 0;

	while (bytes_restantes_leer > 0)
	{
		t_memory_stick *ms_elegido = obtener_memory_stick(dir_actual);
		if (ms_elegido == NULL)
		{
			log_warning(logger, "No se encontro ningun memory stick con la dir. fisica: %d", dir_actual);
			free(buffer_final);
			return NULL;
		}

		int base_ms = ms_elegido->direccion_fisica;
		int tam_ms = ms_elegido->tamanio;

		int dir_local = dir_actual - base_ms;
		int bytes_restantes_ms = tam_ms - dir_local;

		int bytes_leer;
		if (bytes_restantes_leer < bytes_restantes_ms)
		{
			bytes_leer = bytes_restantes_leer;
		}
		else
		{
			bytes_leer = bytes_restantes_ms;
		}

		pthread_mutex_lock(&ms_elegido->mutex_ms);

		void *contenido = pedir_lectura_memory_stick(ms_elegido, dir_local, bytes_leer);
		if (contenido != NULL)
		{
			memcpy(buffer_final + offset_buffer_final, contenido, bytes_leer);
			free(contenido);
		}

		pthread_mutex_unlock(&ms_elegido->mutex_ms);

		bytes_restantes_leer -= bytes_leer;
		dir_actual += bytes_leer;
		offset_buffer_final += bytes_leer;
	}

	return buffer_final;
}

t_memory_stick *obtener_memory_stick(int direccion_fisica)
{
	// Buscamos el MS que contenga la dirección física
	for (int i = 0; i < list_size(lista_memory_sticks); i++)
	{
		t_memory_stick *ms = (t_memory_stick *)list_get(lista_memory_sticks, i);

		if (direccion_fisica >= ms->direccion_fisica &&
			direccion_fisica < (ms->direccion_fisica + ms->tamanio))
		{
			return ms;
		}
	}

	return NULL;
}

void responder_escritura_memoria(int conexion)
{
	t_list *paquete = recibir_paquete(conexion);

	int pid = *(int *)list_get(paquete, 0);
	int direccion_logica = *(int *)list_get(paquete, 1);
	int tamanio = *(int *)list_get(paquete, 2);
	char *datos = (char *)list_get(paquete, 3);

	int direccion_fisica = traducir_direccion_logica_a_fisica(pid, direccion_logica, tamanio);
	bool escritura_ok = false;

	if (direccion_fisica != -1) {
		pthread_mutex_lock(&mutex_memoria_fisica);
		escribir_contenido(direccion_fisica, tamanio, datos);
		pthread_mutex_unlock(&mutex_memoria_fisica);
		escritura_ok = true;
	} else {
		log_error(logger, "Error al traducir dirección lógica %d para PID %d en escritura", direccion_logica, pid);
	}

	log_info(logger, "## PID: %d - Escritura - Dir. Física: %d - Tamaño: %d", pid, direccion_fisica, tamanio);

	t_paquete *nuevo_paquete = crear_paquete(CONFIRMACION_ESCRITURA);
	agregar_a_paquete(nuevo_paquete, &pid, sizeof(int));
	agregar_a_paquete(nuevo_paquete, &escritura_ok, sizeof(bool));
	enviar_paquete(nuevo_paquete, conexion);

	eliminar_paquete(nuevo_paquete);
	list_destroy_and_destroy_elements(paquete, free);
}

void escribir_contenido(int direccion_fisica, int tamanio_escribir, char *datos)
{
	int bytes_restantes_escribir = tamanio_escribir;
	int dir_actual = direccion_fisica;
	int offset_buffer_origen = 0;

	while (bytes_restantes_escribir > 0)
	{
		t_memory_stick *ms_elegido = obtener_memory_stick(dir_actual);
		int base_ms = ms_elegido->direccion_fisica;
		int tam_ms = ms_elegido->tamanio;

		int dir_local = dir_actual - base_ms;
		int bytes_restantes_ms = tam_ms - dir_local;

		int bytes_escribir;
		if (bytes_restantes_escribir < bytes_restantes_ms)
		{
			bytes_escribir = bytes_restantes_escribir;
		}
		else
		{
			bytes_escribir = bytes_restantes_ms;
		}

		pthread_mutex_lock(&ms_elegido->mutex_ms);
		pedir_escritura_memory_stick(ms_elegido, dir_local, bytes_escribir, datos + offset_buffer_origen);
		pthread_mutex_unlock(&ms_elegido->mutex_ms);

		bytes_restantes_escribir -= bytes_escribir;
		dir_actual += bytes_escribir;
		offset_buffer_origen += bytes_escribir;
	}
}

void responder_mem_alloc()
{
	log_debug(logger, "Resolviendo MEM_ALLOC");

	t_list *paquete = recibir_paquete(conexion_ks);
	int pid = *(int *)list_get(paquete, 0);
	int id = *(int *)list_get(paquete, 1);
	int tamanio = *(int *)list_get(paquete, 2);

	if (!hay_espacio(tamanio))
	{
		t_paquete *nuevo_paquete = crear_paquete(ERROR_MEM_ALLOC);
		agregar_a_paquete(nuevo_paquete, &pid, sizeof(int));
		enviar_paquete(nuevo_paquete, conexion_ks);

		log_warning(logger, "El proceso %d no tiene espacio para el segmento %d", pid, id);

		eliminar_paquete(nuevo_paquete);
		list_destroy_and_destroy_elements(paquete, free);

		return;
	}

	t_proceso *proceso = obtener_proceso(pid);
	if (proceso == NULL) {
		list_destroy_and_destroy_elements(paquete, free);
		return;
	}
	t_list *tabla_segmentos_proceso = proceso->contexto.segmentos;

	if (!crear_segmento_nuevo(tabla_segmentos_proceso, id, tamanio))
	{
		// Guardamos el estado pendiente porque requiere compactar
		compactacion_pendiente.pid = pid;
		compactacion_pendiente.tamanio = tamanio;
		compactacion_pendiente.esta_pendiente = true;
		compactacion_pendiente.id_segmento = id;
	}
	else
	{
		t_paquete *paquete_nuevo = crear_paquete(OK_MEM_ALLOC);
		agregar_a_paquete(paquete_nuevo, &pid, sizeof(int));
		enviar_paquete(paquete_nuevo, conexion_ks);
		eliminar_paquete(paquete_nuevo);

		log_info(logger, "## PID: %d - Segmento Creado %d - Tamaño: %d", pid, id, tamanio);
	}

	list_destroy_and_destroy_elements(paquete, free);
}

void ejecutar_compactacion()
{
	compactar();

	// Avisamos que finalizó la compactación
	int op_code = FIN_COMPACTACION;
	send(conexion_ks, &op_code, sizeof(int), 0);

	if (compactacion_pendiente.esta_pendiente)
	{
		t_proceso *proceso = obtener_proceso(compactacion_pendiente.pid);
		t_list *tabla_segmentos_proceso = proceso->contexto.segmentos;

		crear_segmento_nuevo(tabla_segmentos_proceso, compactacion_pendiente.id_segmento, compactacion_pendiente.tamanio);
		log_info(logger, "## PID: %d - Segmento Creado %d - Tamaño: %d", compactacion_pendiente.pid, compactacion_pendiente.id_segmento, compactacion_pendiente.tamanio);

	t_paquete *paquete_respuesta = crear_paquete(OK_MEM_ALLOC);
	agregar_a_paquete(paquete_respuesta, &compactacion_pendiente.pid, sizeof(int));
	enviar_paquete(paquete_respuesta, conexion_ks);
	eliminar_paquete(paquete_respuesta);
	}

	// Reiniciamos el estado de control de pendientes
	compactacion_pendiente.esta_pendiente = false;
}

bool crear_segmento_nuevo(t_list *tabla_segmentos_proceso, int id, int tamanio)
{
	t_hueco *hueco_libre = obtener_hueco_libre(tamanio);
	if (hueco_libre == NULL)
	{
		log_debug(logger, "Es necesario compactar");

		// Avisamos que se va a compactar
		int op_code = PETICION_COMPACTACION;
		send(conexion_ks, &op_code, sizeof(int), 0);

		return false;
	}
	int base_original = hueco_libre->base;
	eliminar_hueco(base_original, tamanio);
	crear_segmento(tabla_segmentos_proceso, base_original, id, tamanio);

	return true;
}

void crear_nuevo_hueco(int base, int tamanio)
{
	t_hueco *nuevo_hueco = malloc(sizeof(t_hueco));
	nuevo_hueco->base = base;
	nuevo_hueco->tamanio = tamanio;

	pthread_mutex_lock(&mutex_memoria_fisica);

	list_add(lista_huecos, nuevo_hueco);
	consolidar_huecos();

	pthread_mutex_unlock(&mutex_memoria_fisica);
}

bool ordenar_huecos_por_base(void *a, void *b)
{
	t_hueco *hueco_a = (t_hueco *)a;
	t_hueco *hueco_b = (t_hueco *)b;
	return hueco_a->base <= hueco_b->base;
}

void consolidar_huecos()
{
	// Ordenamos los huecos por su dirección base de menor a mayor
	list_sort(lista_huecos, ordenar_huecos_por_base);

	int i = 0;
	while (i < list_size(lista_huecos) - 1)
	{
		t_hueco *actual = list_get(lista_huecos, i);
		t_hueco *siguiente = list_get(lista_huecos, i + 1);

		// ¿El hueco actual termina justo donde empieza el siguiente?
		if (actual->base + actual->tamanio == siguiente->base)
		{
			// Fusionamos: el actual absorbe el tamaño del siguiente
			actual->tamanio += siguiente->tamanio;
			list_remove_and_destroy_element(lista_huecos, i + 1, free);
		}
		else
		{
			i++;
		}
	}
}

t_segmento *buscar_segmento(t_list *tabla_segmentos_proceso, int id_buscado)
{
	for (int i = 0; i < list_size(tabla_segmentos_proceso); i++)
	{
		t_segmento *seg = list_get(tabla_segmentos_proceso, i);
		if (seg->id == id_buscado)
		{
			return seg;
		}
	}
	return NULL;
}

t_hueco *obtener_hueco_libre(int tamanio)
{
	pthread_mutex_lock(&mutex_memoria_fisica);

	if (!hay_hueco_suficiente(tamanio))
	{
		pthread_mutex_unlock(&mutex_memoria_fisica);
		return NULL;
	}

	// Buscamos el hueco
	t_hueco *hueco_elegido = implementar_algoritmo_seleccion_hueco(tamanio);

	pthread_mutex_unlock(&mutex_memoria_fisica);

	return hueco_elegido;
}

bool hay_hueco_suficiente(int tamanio)
{
	bool hay_espacio = false;
	for (int i = 0; i < list_size(lista_huecos); i++)
	{
		t_hueco *hueco = (t_hueco *)list_get(lista_huecos, i);
		if (hueco->tamanio >= tamanio)
		{
			hay_espacio = true;
			break;
		}
	}
	return hay_espacio;
}

void compactar()
{
	// Compaction delay
	usleep(compaction_delay * 1000);

	log_debug(logger, "## Compactación: Se ha iniciado el proceso");

	// Ordenar segmentos por base actual para no pisar datos
	pthread_mutex_lock(&mutex_memoria_fisica);
	list_sort(tabla_segmentos, comparar_por_base);
	pthread_mutex_unlock(&mutex_memoria_fisica);

	int proxima_base_libre = 0;

	pthread_mutex_lock(&mutex_memoria_fisica);

	for (int i = 0; i < list_size(tabla_segmentos); i++)
	{
		t_segmento *seg = list_get(tabla_segmentos, i);
		int base_vieja = seg->base;
		int limite_seg = seg->limite;

		if (base_vieja != proxima_base_libre)
		{
			// Mueve el segmenyo en la memoria fisica
			mover_datos_fisicos(base_vieja, proxima_base_libre, limite_seg);

			// Actualizar la estructura
			seg->base = proxima_base_libre;
		}

		proxima_base_libre += limite_seg;
	}

	list_clean_and_destroy_elements(lista_huecos, free);

	// Crear el único hueco restante al final
	int tamanio_total_memoria = obtener_tamanio_total_ms();
	int tamanio_hueco_final = tamanio_total_memoria - proxima_base_libre;

	if (tamanio_hueco_final > 0)
	{
		t_hueco *nuevo_hueco = malloc(sizeof(t_hueco));
		nuevo_hueco->base = proxima_base_libre;
		nuevo_hueco->tamanio = tamanio_hueco_final;
		list_add(lista_huecos, nuevo_hueco);
	}

	pthread_mutex_unlock(&mutex_memoria_fisica);

	log_debug(logger, "## Compactación: Finalizada. Espacio libre contiguo: %d", tamanio_hueco_final);
}

bool comparar_por_base(void *a, void *b)
{
	t_segmento *segmento_a = (t_segmento *)a;
	t_segmento *segmento_b = (t_segmento *)b;

	return segmento_a->base <= segmento_b->base;
}

void mover_datos_fisicos(int base_vieja, int base_nueva, int tamanio)
{
	// Traemos los datos desde el/los MS a un buffer temporal en KM
	void *buffer_temporal = leer_contenido(base_vieja, tamanio);

	// Mandamos ese buffer a la nueva posición física
	escribir_contenido(base_nueva, tamanio, buffer_temporal);

	free(buffer_temporal);
}

t_hueco *implementar_algoritmo_seleccion_hueco(int tamanio)
{
	t_hueco *hueco_elegido = NULL;

	if (strcmp(allocation_strategy, "BEST") == 0)
	{
		hueco_elegido = best_fit(tamanio);
	}
	else
	{
		hueco_elegido = worst_fit(tamanio);
	}

	return hueco_elegido;
}

t_hueco *best_fit(int tamanio_buscado)
{
	t_hueco *mejor_hueco = NULL;

	for (int i = 0; i < list_size(lista_huecos); i++)
	{
		t_hueco *actual = list_get(lista_huecos, i);

		if (actual->tamanio >= tamanio_buscado)
		{
			if (mejor_hueco == NULL || actual->tamanio < mejor_hueco->tamanio)
			{
				mejor_hueco = actual;
			}
		}
	}

	return mejor_hueco;
}

t_hueco *worst_fit(int tamanio_buscado)
{
	t_hueco *peor_hueco = NULL;

	for (int i = 0; i < list_size(lista_huecos); i++)
	{
		t_hueco *actual = list_get(lista_huecos, i);

		if (actual->tamanio >= tamanio_buscado)
		{
			if (peor_hueco == NULL || actual->tamanio > peor_hueco->tamanio)
			{
				peor_hueco = actual;
			}
		}
	}

	return peor_hueco;
}

void eliminar_hueco(int base, int tamanio_segmento)
{
	pthread_mutex_lock(&mutex_memoria_fisica);

	for (int i = 0; i < list_size(lista_huecos); i++)
	{
		t_hueco *hueco = list_get(lista_huecos, i);

		// Buscamos el hueco que coincida con la base donde estamos asignando
		if (hueco->base == base)
		{
			if (hueco->tamanio == tamanio_segmento)
			{
				// El segmento ocupa la totalidad del hueco
				list_remove_and_destroy_element(lista_huecos, i, free);
				log_debug(logger, "Hueco en base %d eliminado por ocupación total", base);
			}
			else
			{
				// El segmento ocupa solo una parte del hueco
				hueco->base += tamanio_segmento;
				hueco->tamanio -= tamanio_segmento;
				log_debug(logger, "Hueco en base %d actualizado. Nueva base: %d, Nuevo tamaño: %d",
						  base, hueco->base, hueco->tamanio);
			}
			break;
		}
	}

	pthread_mutex_unlock(&mutex_memoria_fisica);
}

void crear_segmento(t_list *tabla_segmentos_proceso, int base, int id, int limite)
{
	t_segmento *nuevo_segmento = calloc(1, sizeof(t_segmento));
	nuevo_segmento->base = base;
	nuevo_segmento->id = id;
	nuevo_segmento->limite = limite;
	nuevo_segmento->esta_en_swap = false;

	pthread_mutex_lock(&mutex_memoria_fisica);
	list_add(tabla_segmentos_proceso, nuevo_segmento);
	list_add(tabla_segmentos, nuevo_segmento);
	pthread_mutex_unlock(&mutex_memoria_fisica);
}

void responder_mem_free()
{
	t_list *paquete = recibir_paquete(conexion_ks);
	int pid = *(int *)list_get(paquete, 0);
	int id_segmento = *(int *)list_get(paquete, 1);

	// Buscamos el proceso y su tabla local
	t_proceso *proceso = obtener_proceso(pid);
	if (proceso == NULL) {
		list_destroy_and_destroy_elements(paquete, free);
		return;
	}
	t_list *tabla_segmentos_proceso = proceso->contexto.segmentos;

	// Buscamos el segmento específico para guardar su base y tamaño antes de destruirlo
	t_segmento *seg_a_eliminar = buscar_segmento(tabla_segmentos_proceso, id_segmento);
	int base_liberar = seg_a_eliminar->base;
	int tam_liberar = seg_a_eliminar->limite;

	// Removemos el segmento de la tabla la tabla de segmentos del proceso
	for (int i = 0; i < list_size(tabla_segmentos_proceso); i++)
	{
		t_segmento *s = list_get(tabla_segmentos_proceso, i);
		if (s->id == id_segmento)
		{
			list_remove(tabla_segmentos_proceso, i);
			i--;
			break;
		}
	}

	// Removemos el segmento de la tabla global de segmentos
	pthread_mutex_lock(&mutex_memoria_fisica);
	for (int i = 0; i < list_size(tabla_segmentos); i++)
	{
		t_segmento *s = list_get(tabla_segmentos, i);
		if (s->id == id_segmento && s->base == base_liberar)
		{
			list_remove(tabla_segmentos, i);
			i--;
			break;
		}
	}
	pthread_mutex_unlock(&mutex_memoria_fisica);

	crear_nuevo_hueco(base_liberar, tam_liberar);

	t_paquete *paquete_respuesta = crear_paquete(CONFIRMACION_MEM_FREE);
	agregar_a_paquete(paquete_respuesta, &pid, sizeof(int));
	enviar_paquete(paquete_respuesta, conexion_ks);

	eliminar_paquete(paquete_respuesta);
	free(seg_a_eliminar);
	list_destroy_and_destroy_elements(paquete, free);
}

void suspender_proceso()
{

	t_list *paquete = recibir_paquete(conexion_ks);
	int pid = *(int *)list_get(paquete, 0);

	t_proceso *proceso = obtener_proceso(pid);
	if (proceso != NULL)
	{

		t_list *tabla_segmentos_proceso = proceso->contexto.segmentos;

		for (int i = 0; i < list_size(tabla_segmentos_proceso); i++)
		{
			t_segmento *seg = list_get(tabla_segmentos_proceso, i);

			if (!seg->esta_en_swap)
			{

				int cant_bloques_necesarios = seg->limite / tamanio_bloque_swap;
				if (seg->limite % tamanio_bloque_swap != 0)
					cant_bloques_necesarios++;

				t_swap_segmento *swap_seg = malloc(sizeof(t_swap_segmento));
				swap_seg->id_segmento = seg->id;
				swap_seg->bloques = list_create();

				// Leer contenido de memoria física
				pthread_mutex_lock(&mutex_memoria_fisica);
				char *contenido_segmento = leer_contenido(seg->base, seg->limite);
				pthread_mutex_unlock(&mutex_memoria_fisica);

				pthread_mutex_lock(&mutex_bitmap_swap);
				int offset_contenido = 0;
				for (int b = 0; b < cant_bloques_necesarios; b++)
				{
					int bloque_asignado = -1;
					for (int j = 0; j < cantidad_bloques_swap; j++)
					{
						if (!bitmap_swap[j])
						{
							bitmap_swap[j] = true;
							bloque_asignado = j;
							break;
						}
					}

					int *p_bloque = malloc(sizeof(int));
					*p_bloque = bloque_asignado;
					list_add(swap_seg->bloques, p_bloque);

					char *datos_bloque = calloc(1, tamanio_bloque_swap);
					int bytes_a_copiar = tamanio_bloque_swap;
					if (offset_contenido + tamanio_bloque_swap > seg->limite)
					{
						bytes_a_copiar = seg->limite - offset_contenido;
					}
					memcpy(datos_bloque, contenido_segmento + offset_contenido, bytes_a_copiar);

					// Enviar bloque a SWAP
					t_paquete *paq_swap = crear_paquete(ESCRIBIR_BLOQUE);
					agregar_a_paquete(paq_swap, &bloque_asignado, sizeof(int));
					agregar_a_paquete(paq_swap, datos_bloque, tamanio_bloque_swap);
					enviar_paquete(paq_swap, conexion_swap);
					eliminar_paquete(paq_swap);

					// Esperar respuesta de SWAP
					sem_wait(&sem_escritura_swap);

					free(datos_bloque);
					offset_contenido += bytes_a_copiar;
				}
				pthread_mutex_unlock(&mutex_bitmap_swap);

				list_add(proceso->tabla_swap_segmentos, swap_seg);
				free(contenido_segmento);

				int base_liberar = seg->base;
				int tam_liberar = seg->limite;

				pthread_mutex_lock(&mutex_memoria_fisica);
				for (int j = 0; j < list_size(tabla_segmentos); j++)
				{
					t_segmento *s = list_get(tabla_segmentos, j);
					if (s->id == seg->id && s->base == base_liberar)
					{
						list_remove(tabla_segmentos, j);
						j--;
						break;
					}
				}
				pthread_mutex_unlock(&mutex_memoria_fisica);

				crear_nuevo_hueco(base_liberar, tam_liberar);

				seg->base = -1;
				seg->esta_en_swap = true;
			}
		}

		proceso->esta_en_swap = true;
	}

	log_debug(logger, "Proceso de pid: %d suspendido", pid);

	list_destroy_and_destroy_elements(paquete, free);
}

void des_suspender_proceso()
{
	t_list *paquete = recibir_paquete(conexion_ks);
	int pid = *(int *)list_get(paquete, 0);

	int memoria_proceso = obtener_memoria_proceso(pid);
	if (!hay_espacio(memoria_proceso))
	{
		t_paquete *nuevo_paquete = crear_paquete(ERROR_DES_SUSPENCION);
		agregar_a_paquete(nuevo_paquete, &pid, sizeof(int));
		enviar_paquete(nuevo_paquete, conexion_ks);

		log_warning(logger, "No hay espacion para des-suspender el proceso %d", pid);

		eliminar_paquete(nuevo_paquete);
		list_destroy_and_destroy_elements(paquete, free);
		return;
	}

	t_proceso *proceso = obtener_proceso(pid);
	if (proceso != NULL && proceso->esta_en_swap)
	{
		for (int i = 0; i < list_size(proceso->tabla_swap_segmentos); i++)
		{
			t_swap_segmento *swap_seg = list_get(proceso->tabla_swap_segmentos, i);

			t_segmento *seg = buscar_segmento(proceso->contexto.segmentos, swap_seg->id_segmento);

			t_hueco *hueco = obtener_hueco_libre(seg->limite);

			seg->base = hueco->base;
			eliminar_hueco(hueco->base, seg->limite);

			pthread_mutex_lock(&mutex_memoria_fisica);
			list_add(tabla_segmentos, seg);
			pthread_mutex_unlock(&mutex_memoria_fisica);

			int offset_contenido = 0;
			for (int b = 0; b < list_size(swap_seg->bloques); b++)
			{
				int bloque = *(int *)list_get(swap_seg->bloques, b);

				pthread_mutex_lock(&mutex_lectura_swap);

				t_paquete *paq_swap = crear_paquete(LEER_BLOQUE);
				agregar_a_paquete(paq_swap, &bloque, sizeof(int));
				enviar_paquete(paq_swap, conexion_swap);
				eliminar_paquete(paq_swap);

				int bytes_a_escribir = tamanio_bloque_swap;
				if (offset_contenido + tamanio_bloque_swap > seg->limite)
				{
					bytes_a_escribir = seg->limite - offset_contenido;
				}

				sem_wait(&sem_lectura_swap);

				pthread_mutex_lock(&mutex_memoria_fisica);
				escribir_contenido(seg->base + offset_contenido, bytes_a_escribir, buffer_lectura_swap);
				pthread_mutex_unlock(&mutex_memoria_fisica);

				free(buffer_lectura_swap);
				buffer_lectura_swap = NULL;

				pthread_mutex_unlock(&mutex_lectura_swap);

				offset_contenido += bytes_a_escribir;

				pthread_mutex_lock(&mutex_bitmap_swap);
				bitmap_swap[bloque] = false;
				pthread_mutex_unlock(&mutex_bitmap_swap);
			}

			seg->esta_en_swap = false;
		}

		// Liberamos los segmentos en swap y la tabla de segmentos en swap del proceso
		for (int i = 0; i < list_size(proceso->tabla_swap_segmentos); i++)
		{
			t_swap_segmento *segmento_swap = list_get(proceso->tabla_swap_segmentos, i);
			list_destroy_and_destroy_elements(segmento_swap->bloques, free);
			free(segmento_swap);
		}
		list_clean(proceso->tabla_swap_segmentos);

		proceso->esta_en_swap = false;

		t_paquete *nuevo_paquete = crear_paquete(OK_DES_SUSPENCION);
		agregar_a_paquete(nuevo_paquete, &pid, sizeof(int));
		enviar_paquete(nuevo_paquete, conexion_ks);
		eliminar_paquete(nuevo_paquete);
	}

	list_destroy_and_destroy_elements(paquete, free);
}

void finalizar_proceso()
{
	t_list *paquete = recibir_paquete(conexion_ks);
	int pid = *(int *)list_get(paquete, 0);

	t_proceso *proceso = obtener_proceso(pid);
	if (proceso != NULL)
	{
		// Lo sacamos de la lista global manualmente porque el sistema sigue corriendo
		pthread_mutex_lock(&mutex_lista_procesos);
		list_remove_element(lista_procesos, proceso);
		pthread_mutex_unlock(&mutex_lista_procesos);

		// Destruimos el proceso con sus estructuras
		destruir_proceso_total(proceso);
	}

	list_destroy_and_destroy_elements(paquete, free);
}

void liberar_segmento(t_segmento *seg_a_eliminar)
{
	int id_segmento = seg_a_eliminar->id;
	int base_liberar = seg_a_eliminar->base;
	int tam_liberar = seg_a_eliminar->limite;

	// Solo debemos limpiar la memoria física si el segmento estaba realmente activo en ella.
	if (!seg_a_eliminar->esta_en_swap && base_liberar != -1)
	{
		pthread_mutex_lock(&mutex_memoria_fisica);
		for (int i = 0; i < list_size(tabla_segmentos); i++)
		{
			t_segmento *s = list_get(tabla_segmentos, i);
			if (s->id == id_segmento && s->base == base_liberar)
			{
				list_remove(tabla_segmentos, i);
				i--;
				break;
			}
		}
		pthread_mutex_unlock(&mutex_memoria_fisica);

		crear_nuevo_hueco(base_liberar, tam_liberar);
	}

	free(seg_a_eliminar);
}

void liberar_instrucciones(t_proceso *proceso)
{
	if (proceso->instrucciones != NULL)
	{
		list_destroy_and_destroy_elements(proceso->instrucciones, free);
	}
}

void destruir_proceso_total(t_proceso *proceso)
{
	// Si el proceso está en swap, liberamos los bloques en el bitmap y las estructuras
	if (proceso->esta_en_swap)
	{
		for (int i = 0; i < list_size(proceso->tabla_swap_segmentos); i++)
		{
			t_swap_segmento *swap_seg = list_get(proceso->tabla_swap_segmentos, i);

			pthread_mutex_lock(&mutex_bitmap_swap);
			for (int j = 0; j < list_size(swap_seg->bloques); j++)
			{
				int bloque = *(int *)list_get(swap_seg->bloques, j);
				bitmap_swap[bloque] = false;
			}
			pthread_mutex_unlock(&mutex_bitmap_swap);

			list_destroy_and_destroy_elements(swap_seg->bloques, free);
			free(swap_seg);
		}
	}
	list_destroy(proceso->tabla_swap_segmentos);

	// Vaciamos los segmentos del proceso
	t_list *tabla_segmentos_proceso = proceso->contexto.segmentos;
	while (list_size(tabla_segmentos_proceso) > 0)
	{
		t_segmento *seg_a_eliminar = list_remove(tabla_segmentos_proceso, 0);
		liberar_segmento(seg_a_eliminar);
	}
	list_destroy(tabla_segmentos_proceso);

	// Liberamos las instrucciones de texto
	liberar_instrucciones(proceso);

	// Liberamos la estructura del proceso
	free(proceso);
}

/*---------------------------------------------------CPU-------------------------------------------------------------*/

void *atender_cpu(void *conexion)
{
	int conex_cpu = *(int *)conexion;

	t_list *datos_cpu = recibir_paquete(conex_cpu);

	int id = *(int *)list_get(datos_cpu, 0);

	log_info(logger, "## CPU %d Conectada", id);

	uint32_t tamanio_maximo_segmento = config_get_int_value(config, "SEGMENT_MAX_SIZE");
	t_paquete *paquete = crear_paquete(TAM_MAX_SEGMENTO);
	agregar_a_paquete(paquete, &tamanio_maximo_segmento, sizeof(uint32_t));
	enviar_paquete(paquete, conex_cpu);
	eliminar_paquete(paquete);

	pthread_mutex_lock(&mutex_memoria_fisica);
    int cantidad_ms = list_size(lista_memory_sticks);
    
    t_paquete *paquete_ms = crear_paquete(LISTA_MEMORY_STICKS);

    for (int i = 0; i < cantidad_ms; i++)
    {
        t_memory_stick *ms = list_get(lista_memory_sticks, i);
        
        agregar_a_paquete(paquete_ms, &(ms->id), sizeof(int));
        agregar_a_paquete(paquete_ms, &(ms->direccion_fisica), sizeof(int));
        agregar_a_paquete(paquete_ms, &(ms->tamanio), sizeof(int));
        agregar_a_paquete(paquete_ms, ms->ip, strlen(ms->ip) + 1);
        agregar_a_paquete(paquete_ms, ms->puerto, strlen(ms->puerto) + 1);
    }
    
    enviar_paquete(paquete_ms, conex_cpu);
    eliminar_paquete(paquete_ms);
    pthread_mutex_unlock(&mutex_memoria_fisica);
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

		case SOLICITUD_ESCRITURA_MEMORIA:
			responder_escritura_memoria(conexion);
			break;

		default:
			log_warning(logger, "CPU se ha desconectado");
			close(conexion);
			return;
		}
	}
}

void responder_contexto_ejecucion(int conexion)
{
	t_list *paquete = recibir_paquete(conexion);

	int pid = *(int *)list_get(paquete, 0);

	list_destroy_and_destroy_elements(paquete, free);

	t_proceso *proceso = obtener_proceso(pid);
	if (proceso == NULL)
	{
		log_warning(logger, "No se encontró el proceso %d para responder contexto", pid);
		return;
	}
	t_contexto_ejecucion *contexto = &(proceso->contexto);

	t_paquete *nuevo_paquete = crear_paquete(RESPUESTA_CONTEXTO_EJECUCION);

	agregar_a_paquete(nuevo_paquete, &(contexto->registros), sizeof(t_registros));

	int cant_segmentos = list_size(contexto->segmentos);
	agregar_a_paquete(nuevo_paquete, &cant_segmentos, sizeof(int));
	for (int i = 0; i < cant_segmentos; i++)
	{
		t_segmento *seg = list_get(contexto->segmentos, i);
		agregar_a_paquete(nuevo_paquete, seg, sizeof(t_segmento));
	}
	enviar_paquete(nuevo_paquete, conexion);

	eliminar_paquete(nuevo_paquete);
}

void actualizar_contexto_ejecucion(int conexion)
{
	t_list *paquete = recibir_paquete(conexion);
	int pid = *(int *)list_get(paquete, 0);
	t_registros *registros = list_get(paquete, 1);

	actualizar_registros(pid, registros);
	list_destroy_and_destroy_elements(paquete, free);

	int op_code = OK_ACTUALIZAR_CONTEXTO_EJECUCION;
	send(conexion, &op_code, sizeof(int), 0);
}

void actualizar_registros(int pid, t_registros *registros_actualizados)
{
	t_proceso *proceso = obtener_proceso(pid);
	if (proceso != NULL)
	{
		proceso->contexto.registros = *registros_actualizados;
	}
}

void responder_instruccion(int conexion)
{
	t_list *paquete = recibir_paquete(conexion);
	int pid = *(int *)list_get(paquete, 0);
	uint32_t pc = *(uint32_t *)list_get(paquete, 1);

	// Instruction delay
	usleep(instruction_delay * 1000);

	char *instruccion = obtener_instruccion(pid, pc);

	if (instruccion == NULL) {
		return;
	}

	t_paquete *nuevo_paquete = crear_paquete(RESPUESTA_INSTRUCCION);
	agregar_a_paquete(nuevo_paquete, instruccion, strlen(instruccion) + 1);
	enviar_paquete(nuevo_paquete, conexion);

	eliminar_paquete(nuevo_paquete);
	list_destroy_and_destroy_elements(paquete, free);
}

t_proceso *obtener_proceso(int pid)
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
	log_warning(logger, "Proceso PID: %d no encontrado", pid);
	pthread_mutex_unlock(&mutex_lista_procesos);
	return NULL;
}

char *obtener_instruccion(int pid, uint32_t pc)
{
	t_proceso *proceso = obtener_proceso(pid);
	if(proceso == NULL){
		log_warning(logger, "No se encontro el proceso %d", pid);
		return NULL;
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

	int tamanio = *(int *)list_get(datos_memory_stick, 0);
	char *ip = string_duplicate((char *)list_get(datos_memory_stick, 2));
    char *puerto = string_duplicate((char *)list_get(datos_memory_stick, 4));

	t_memory_stick *ms = malloc(sizeof(t_memory_stick));
	ms->conexion = conex_ms;
	ms->tamanio = tamanio;
	ms->ip = ip;
	ms->puerto = puerto;
	ms->buffer_lectura = NULL;
	
	sem_init(&ms->sem_lectura, 0, 0);
	sem_init(&ms->sem_escritura, 0, 0);

	pthread_mutex_init(&ms->mutex_ms, NULL);

	pthread_mutex_lock(&mutex_memoria_fisica);

	ms->id = list_size(lista_memory_sticks) + 1;
	ms->direccion_fisica = obtener_direccion_fisica();

	actualizar_hueco(ms->direccion_fisica, tamanio);

	list_add(lista_memory_sticks, ms);

	notificar_aumento_memoria();
	notificar_nuevo_memory_stick(ms);

	pthread_mutex_unlock(&mutex_memoria_fisica);

	log_info(logger, "## Memory Stick de %d bytes Conectada", tamanio);

	recibir_operaciones_ms(ms);

	list_destroy_and_destroy_elements(datos_memory_stick, free);
	free(conexion);

	return NULL;
}

void recibir_operaciones_ms(t_memory_stick *ms)
{
	int conexion_ms = ms->conexion;
	while(1)
	{
		int cod_op = recibir_operacion(conexion_ms);
		switch(cod_op)
		{
			case CONFIRMACION_LECTURA:
			{
				t_list *paquete_recibido = recibir_paquete(conexion_ms);
				char *contenido_recibido = (char *)list_get(paquete_recibido, 0);
				int tamanio_recibido = *(int *)list_get(paquete_recibido, 1);
		
				char *contenido = malloc(tamanio_recibido);
				memcpy(contenido, contenido_recibido, tamanio_recibido);
		
				list_destroy_and_destroy_elements(paquete_recibido, free);

				ms->buffer_lectura = contenido;
				sem_post(&ms->sem_lectura);
				
			}
			case CONFIRMACION_ESCRITURA:
				sem_post(&ms->sem_escritura);
				break;
			default:
				notificar_memoria_corrupta();
				log_warning(logger, "Memory stick %d se ha desconectado", ms->id);

				// FIX: Remover de la lista global de forma thread-safe antes de liberar
				pthread_mutex_lock(&mutex_memoria_fisica);
				list_remove_element(lista_memory_sticks, ms);
				pthread_mutex_unlock(&mutex_memoria_fisica);

				sem_destroy(&ms->sem_lectura);
				sem_destroy(&ms->sem_escritura);
				
				pthread_mutex_destroy(&ms->mutex_ms);
				
				free(ms->ip);
				free(ms->puerto);
				if (ms->buffer_lectura != NULL) {
				    free(ms->buffer_lectura);
				}
				free(ms);

				close(conexion_ms);
				return;
		}
	}
}

void notificar_aumento_memoria()
{
	log_debug(logger, "Se ha conectado una memory stick nueva");

	int op_code = AUMENTO_MEMORIA;
	send(conexion_ks, &op_code, sizeof(int), 0);
}

void notificar_nuevo_memory_stick(t_memory_stick *ms)
{
	t_paquete *paquete = crear_paquete(NUEVO_MEMORY_STICK);
	agregar_a_paquete(paquete, &ms->id, sizeof(int));
	agregar_a_paquete(paquete, &ms->direccion_fisica, sizeof(int));
	agregar_a_paquete(paquete, &ms->tamanio, sizeof(int));
	agregar_a_paquete(paquete, ms->ip, strlen(ms->ip) + 1);
	agregar_a_paquete(paquete, ms->puerto, strlen(ms->puerto) + 1);
	
	pthread_mutex_lock(&mutex_lista_cpus_conectadas);
    for (int i = 0; i < list_size(lista_cpus_conectadas); i++)
    {
        int socket_cpu = (int)(intptr_t)list_get(lista_cpus_conectadas, i);
        enviar_paquete(paquete, socket_cpu);
    }
    pthread_mutex_unlock(&mutex_lista_cpus_conectadas);
	eliminar_paquete(paquete);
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

void notificar_memoria_corrupta()
{
	int op_code = MEMORIA_CORRUPTA;
	send(conexion_ks, &op_code, sizeof(int), 0);
}

int obtener_tamanio_total_ms()
{
	int total = 0;

	for (int i = 0; i < list_size(lista_memory_sticks); i++)
	{
		t_memory_stick *ms = list_get(lista_memory_sticks, i);
		total += ms->tamanio;
	}

	return total;
}

void *pedir_lectura_memory_stick(t_memory_stick *ms, int direccion_fisica, int tamanio)
{
	t_paquete *paquete = crear_paquete(SOLICITUD_LECTURA_MEMORIA);
	agregar_a_paquete(paquete, &direccion_fisica, sizeof(int));
	agregar_a_paquete(paquete, &tamanio, sizeof(int));


	enviar_paquete(paquete, ms->conexion);
	eliminar_paquete(paquete);

	sem_wait(&ms->sem_lectura);
	char *contenido = ms->buffer_lectura;
	

	return contenido;
}

bool pedir_escritura_memory_stick(t_memory_stick *ms, int direccion_fisica, int tamanio, void *contenido)
{
	t_paquete *paquete = crear_paquete(SOLICITUD_ESCRITURA_MEMORIA);
	agregar_a_paquete(paquete, &direccion_fisica, sizeof(int));
	agregar_a_paquete(paquete, &tamanio, sizeof(int));
	agregar_a_paquete(paquete, contenido, tamanio);
	enviar_paquete(paquete, ms->conexion);
	eliminar_paquete(paquete);

	sem_wait(&ms->sem_escritura);

	return true;
}

/*---------------------------------------------------SWAP-------------------------------------------------------------*/

void *atender_swap(void *arg)
{
	t_list *datos_swap = recibir_paquete(conexion_swap);

	tamanio_bloque_swap = *(int *)list_get(datos_swap, 0);
	log_debug(logger, "Tamanio bloque del swap: %d", tamanio_bloque_swap);

	int tamanio_total = *(int *)list_get(datos_swap, 1);
	log_debug(logger, "Tamanio total del swap: %d", tamanio_total);

	cantidad_bloques_swap = tamanio_total / tamanio_bloque_swap;
	bitmap_swap = malloc(cantidad_bloques_swap * sizeof(bool));
	for (int i = 0; i < cantidad_bloques_swap; i++)
	{
		bitmap_swap[i] = false;
	}
	pthread_mutex_init(&mutex_bitmap_swap, NULL);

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
		{
			sem_post(&sem_escritura_swap);
			break;
		}
		case LECTURA_EXITOSA:
		{
			t_list *paq_resp = recibir_paquete(conexion_swap);
			buffer_lectura_swap = (char *)list_get(paq_resp, 0);

			sem_post(&sem_lectura_swap);

			list_destroy(paq_resp);
			break;
		}
		default:
			log_warning(logger, "SWAP se ha desconectado");
			close(conexion_swap);
			return;
			break;
		}
	}
}