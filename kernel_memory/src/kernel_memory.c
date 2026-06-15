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
pthread_mutex_t mutex_memoria_fisica;
t_list *lista_huecos;
t_list *tabla_segmentos;
int tamanio_bloque_swap;
int cantidad_bloques_swap;
bool *bitmap_swap;
pthread_mutex_t mutex_bitmap_swap;
sem_t sem_respuesta_swap;
sem_t sem_escritura_ms;
char *buffer_lectura_swap = NULL;
t_alloc_pendiente alloc_pendiente = { .esta_pendiente = false };

/*---------------------------------------------------MAIN-------------------------------------------------------------*/

int main(int argc, char *argv[])
{

	error_argumentos(argc, 1);

	pthread_mutex_init(&mutex_lista_procesos, NULL);
	pthread_mutex_init(&mutex_memoria_fisica, NULL);
	sem_init(&sem_respuesta_swap, 0, 0);
	sem_init(&sem_escritura_ms, 0, 0);

	char *puerto;
	char *archivo_config = argv[1];
	lista_memory_sticks = list_create();
	lista_procesos = list_create();
	lista_huecos = list_create();
	tabla_segmentos = list_create();
	config = procesar_config(archivo_config);
	t_log_level log_level = procesar_log_level(config);

	logger = iniciar_logger("kernel_memory.log", "KERNEL_MEMORY", log_level);

	puerto = procesar_puerto(config);
	scripts_basepath = config_get_string_value(config, "SCRIPTS_BASEPATH");
	allocation_strategy = config_get_string_value(config, "ALLOCATION_STRATEGY");
	tamanio_max_segmento = config_get_int_value(config, "SEGMENT_MAX_SIZE");

	int server_fd = iniciar_servidor(puerto);

	esperar_conexiones(server_fd);

	log_destroy(logger);
	config_destroy(config);

	list_destroy_and_destroy_elements(lista_memory_sticks, free);
	list_destroy_and_destroy_elements(lista_huecos, free);
	list_destroy_and_destroy_elements(tabla_segmentos, free);

	pthread_mutex_destroy(&mutex_lista_procesos);
	pthread_mutex_destroy(&mutex_memoria_fisica);
	pthread_mutex_destroy(&mutex_bitmap_swap);

	sem_destroy(&sem_respuesta_swap);
	sem_destroy(&sem_escritura_ms);

	free(bitmap_swap);
	free(buffer_lectura_swap);

	// Destruimos los procesos que quedaron activos
	list_destroy_and_destroy_elements(lista_procesos, (void*)destruir_proceso_total);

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
			log_error(logger, "KS se ha desconectado");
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
	int pid = *(int *)list_get(paquete, 0);

	int memoria_proceso = obtener_memoria_proceso(pid);
	bool resultado = hay_espacio(memoria_proceso);

	t_paquete *nuevo_paquete = crear_paquete(RESPUESTA_ESPACIO_MEMORIA);
	agregar_a_paquete(nuevo_paquete, &pid, sizeof(int));
	agregar_a_paquete(nuevo_paquete, &resultado, sizeof(bool));
	enviar_paquete(nuevo_paquete, conexion_ks);

	eliminar_paquete(nuevo_paquete);
	list_destroy_and_destroy_elements(paquete, free);
}

int obtener_memoria_proceso(int pid)
{
	int memoria_proceso = 0;

	t_proceso *proceso = obtener_proceso(pid);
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

void responder_lectura_memoria()
{
	t_list *paquete = recibir_paquete(conexion_ks);
	int pid = *(int *)list_get(paquete, 0);
	int direccion_fisica = *(int *)list_get(paquete, 1);
	int tamanio = *(int *)list_get(paquete, 2);

	pthread_mutex_lock(&mutex_memoria_fisica);
	char *contenido = leer_contenido(direccion_fisica, tamanio);
	pthread_mutex_unlock(&mutex_memoria_fisica);

	t_paquete *nuevo_paquete = crear_paquete(RESPUESTA_LECTURA_MEMORIA);
	agregar_a_paquete(nuevo_paquete, &pid, sizeof(int));
	agregar_a_paquete(nuevo_paquete, contenido, tamanio);
	enviar_paquete(nuevo_paquete, conexion_ks);

	list_destroy_and_destroy_elements(paquete, free);
	eliminar_paquete(nuevo_paquete);
	free(contenido);
}

char *leer_contenido(int direccion_fisica, int tamanio_leer)
{
	char *buffer_final = malloc(tamanio_leer);
	int bytes_restantes_leer = tamanio_leer;
	int dir_actual = direccion_fisica;
	int offset_buffer_final = 0;

	while (bytes_restantes_leer > 0)
	{
		t_memory_stick *ms_elegido = obtener_memory_stick(dir_actual);
		if (ms_elegido == NULL)
		{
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

		// Se envia la solicitud de lectura al ms
		t_paquete *paquete = crear_paquete(SOLICITUD_LECTURA_MEMORIA);
		agregar_a_paquete(paquete, &dir_local, sizeof(int));
		agregar_a_paquete(paquete, &bytes_leer, sizeof(int));
		enviar_paquete(paquete, ms_elegido->conexion);
		eliminar_paquete(paquete);

		// Se espera a la respuesta y se guarda en el buffer final
		sem_wait(&ms_elegido->sem_lectura);
		memcpy(buffer_final + offset_buffer_final, ms_elegido->buffer_lectura, bytes_leer);

		pthread_mutex_unlock(&ms_elegido->mutex_ms);

		bytes_restantes_leer -= bytes_leer;
		dir_actual += bytes_leer;
		offset_buffer_final += bytes_leer;
	}

	return buffer_final;
}

t_memory_stick *obtener_memory_stick(int direccion_fisica)
{
	t_memory_stick *ms_elegido = NULL;

	// Buscamos el MS que contenga la dirección física
	for (int i = 0; i < list_size(lista_memory_sticks); i++)
	{
		t_memory_stick *ms = (t_memory_stick *)list_get(lista_memory_sticks, i);

		if (direccion_fisica >= ms->direccion_fisica &&
			direccion_fisica < (ms->direccion_fisica + ms->tamanio))
		{
			ms_elegido = ms;
			break;
		}
	}

	if (ms_elegido == NULL)
	{
		log_error(logger, "Error: La dirección física %d está fuera del rango de la RAM", direccion_fisica);
		return NULL;
	}

	return ms_elegido;
}

void responder_escritura_memoria()
{
	t_list *paquete = recibir_paquete(conexion_ks);

	int pid = *(int *)list_get(paquete, 0);
	int direccion_fisica = *(int *)list_get(paquete, 1);
	int tamanio = *(int *)list_get(paquete, 2);
	char *datos = (char *)list_get(paquete, 3);

	pthread_mutex_lock(&mutex_memoria_fisica);
	escribir_contenido(direccion_fisica, tamanio, datos);
	pthread_mutex_unlock(&mutex_memoria_fisica);

	t_paquete *nuevo_paquete = crear_paquete(CONFIRMACION_ESCRITURA);
	agregar_a_paquete(nuevo_paquete, &pid, sizeof(int));
	enviar_paquete(nuevo_paquete, conexion_ks);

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

		// Se envia la solicitud de escritura al ms
		t_paquete *paquete = crear_paquete(SOLICITUD_ESCRITURA_MEMORIA);
		agregar_a_paquete(paquete, &dir_local, sizeof(int));
		agregar_a_paquete(paquete, &bytes_escribir, sizeof(int));
		agregar_a_paquete(paquete, datos + offset_buffer_origen, bytes_escribir);
		enviar_paquete(paquete, ms_elegido->conexion);
		eliminar_paquete(paquete);

		// Se espera la confirmacion de la escritura
		sem_wait(&sem_escritura_ms);

		bytes_restantes_escribir -= bytes_escribir;
		dir_actual += bytes_escribir;
		offset_buffer_origen += bytes_escribir;
	}
}

void responder_mem_alloc()
{
	t_list *paquete = recibir_paquete(conexion_ks);
	int pid = *(int *)list_get(paquete, 0);
	int id = *(int *)list_get(paquete, 1);
	int tamanio = *(int *)list_get(paquete, 2);

	t_proceso *proceso = obtener_proceso(pid);
	t_list *tabla_segmentos_proceso = proceso->contexto.segmentos;

	bool alloc_exitoso = false;

	if (buscar_segmento(tabla_segmentos_proceso, id) != NULL)
	{
		if (!agrandar_segmento_existente(tabla_segmentos_proceso, id, tamanio))
		{
			// Si no se puede agrandar de forma contigua, guardamos pendiente
			alloc_pendiente.pid = pid;
			alloc_pendiente.id = id;
			alloc_pendiente.tamanio = tamanio;
			alloc_pendiente.esta_pendiente = true;

			// Solicitamos la compactación al KS
			t_paquete *paquete_comp = crear_paquete(PETICION_COMPACTACION);
			enviar_paquete(paquete_comp, conexion_ks);
			eliminar_paquete(paquete_comp);
		}
		else
		{
			t_paquete *paquete_nuevo = crear_paquete(OK_ESPACIO_MEMORIA);
			agregar_a_paquete(paquete_nuevo, &pid, sizeof(int));
			enviar_paquete(paquete_nuevo, conexion_ks);
			eliminar_paquete(paquete_nuevo);
		}
	}
	else
	{
		if (!crear_segmento_nuevo(tabla_segmentos_proceso, id, tamanio))
		{
			// Guardamos el estado pendiente porque requiere compactar
			alloc_pendiente.pid = pid;
			alloc_pendiente.id = id;
			alloc_pendiente.tamanio = tamanio;
			alloc_pendiente.esta_pendiente = true;

			// Solicitamos la compactación al KS
			t_paquete *paquete_comp = crear_paquete(PETICION_COMPACTACION);
			enviar_paquete(paquete_comp, conexion_ks);
			eliminar_paquete(paquete_comp);
		}
		else
		{
			t_paquete *paquete_nuevo = crear_paquete(OK_ESPACIO_MEMORIA);
			agregar_a_paquete(paquete_nuevo, &pid, sizeof(int));
			enviar_paquete(paquete_nuevo, conexion_ks);
			eliminar_paquete(paquete_nuevo);

			log_info(logger, "## PID: %d - Segmento Creado %d - Tamaño: %d", pid, id, tamanio);
		}
	}
	list_destroy_and_destroy_elements(paquete, free);
}

void ejecutar_compactacion()
{
	compactar();

    // Avisamos que finalizó la compactación
    t_paquete *nuevo_paquete = crear_paquete(FIN_COMPACTACION);
    enviar_paquete(nuevo_paquete, conexion_ks);
    eliminar_paquete(nuevo_paquete);

	bool exito = false;
	if (alloc_pendiente.esta_pendiente)
	{
		t_proceso *proceso = obtener_proceso(alloc_pendiente.pid);
		t_list *tabla_segmentos_proceso = proceso->contexto.segmentos;
		
		if (buscar_segmento(tabla_segmentos_proceso, alloc_pendiente.id) != NULL)
		{
			exito = agrandar_segmento_existente(tabla_segmentos_proceso, alloc_pendiente.id, alloc_pendiente.tamanio);
		}
		else
		{
			exito = crear_segmento_nuevo(tabla_segmentos_proceso, alloc_pendiente.id, alloc_pendiente.tamanio);
			log_info(logger, "## PID: %d - Segmento Creado %d - Tamaño: %d", alloc_pendiente.pid, alloc_pendiente.id, alloc_pendiente.tamanio);
		}
	}

	t_paquete *paquete_respuesta = crear_paquete(exito ? OK_ESPACIO_MEMORIA : ERROR_OUT_OF_MEMORY);
	agregar_a_paquete(paquete_respuesta, &alloc_pendiente.pid, sizeof(int));
	enviar_paquete(paquete_respuesta, conexion_ks);
	eliminar_paquete(paquete_respuesta);

	// Reiniciamos el estado de control de pendientes
	alloc_pendiente.esta_pendiente = false;
}

bool crear_segmento_nuevo(t_list *tabla_segmentos_proceso, int id, int tamanio)
{
	t_hueco *hueco_libre = obtener_hueco_libre(tamanio);
	if (hueco_libre == NULL) {
		return false;
	}
	eliminar_hueco(hueco_libre->base, tamanio);
	crear_segmento(tabla_segmentos_proceso, hueco_libre->base, id, tamanio);

	return true;
}

bool agrandar_segmento_existente(t_list *tabla_segmentos_proceso, int id, int tamanio_agrandar)
{
	t_segmento *segmento = buscar_segmento(tabla_segmentos_proceso, id);
	int tamanio_actual = segmento->limite;
	int nuevo_tamanio = tamanio_actual + tamanio_agrandar;

	// Hay hueco suficiente?
	t_hueco *hueco_libre = obtener_hueco_libre(nuevo_tamanio);
	if (hueco_libre == NULL) {
		return false;
	}

	pthread_mutex_lock(&mutex_memoria_fisica);
	// Hay un hueco seguido al segmento que tiene el tamanio suficiente para agrandar el segmento?
	for (int i = 0; i < list_size(lista_huecos); i++)
	{
		t_hueco *hueco = list_get(lista_huecos, i);

		if (hueco->base == (segmento->base + segmento->limite))
		{
			if (hueco->tamanio >= tamanio_agrandar)
			{
				if (hueco->tamanio == tamanio_agrandar)
				{
					list_remove_and_destroy_element(lista_huecos, i, free);
				}
				else
				{
					hueco->base += tamanio_agrandar;
					hueco->tamanio -= tamanio_agrandar;
				}
				segmento->limite = nuevo_tamanio;
				pthread_mutex_unlock(&mutex_memoria_fisica);

				return true;
			}
		}
	}
	pthread_mutex_unlock(&mutex_memoria_fisica);

	int nueva_base = hueco_libre->base;
	int base_vieja = segmento->base;

	// Ocupamos el nuevo espacio, movemos los bytes actuales y liberamos el bloque viejo
	eliminar_hueco(nueva_base, nuevo_tamanio);
	pthread_mutex_lock(&mutex_memoria_fisica);
	mover_datos_fisicos(base_vieja, nueva_base, tamanio_actual);
	pthread_mutex_unlock(&mutex_memoria_fisica);
	crear_nuevo_hueco(base_vieja, tamanio_actual);

	// Actualizamos el descriptor del segmento
	segmento->base = nueva_base;
	segmento->limite = nuevo_tamanio;

	log_debug(logger, "Se agrando el segmento existente con id: %d", id);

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

bool ordenar_huecos_por_base(void *a, void *b) {
    t_hueco *hueco_a = (t_hueco *)a;
    t_hueco *hueco_b = (t_hueco *)b;
    return hueco_a->base <= hueco_b->base;
}

void consolidar_huecos() {
    // Ordenamos los huecos por su dirección base de menor a mayor
    list_sort(lista_huecos, ordenar_huecos_por_base);

    int i = 0;
    while (i < list_size(lista_huecos) - 1) {
        t_hueco *actual = list_get(lista_huecos, i);
        t_hueco *siguiente = list_get(lista_huecos, i + 1);

        // ¿El hueco actual termina justo donde empieza el siguiente?
        if (actual->base + actual->tamanio == siguiente->base) {
            // Fusionamos: el actual absorbe el tamaño del siguiente
            actual->tamanio += siguiente->tamanio;
            list_remove_and_destroy_element(lista_huecos, i + 1, free);
            
        } else {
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

        // Avisamos que se va a compactar
        t_paquete *paquete = crear_paquete(PETICION_COMPACTACION);
        enviar_paquete(paquete, conexion_ks);
        eliminar_paquete(paquete);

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
	log_debug(logger, "## Compactación: Se ha iniciado el proceso");

	// Ordenar segmentos por base actual para no pisar datos
	pthread_mutex_lock(&mutex_memoria_fisica);
	list_sort(tabla_segmentos, comparar_por_base);
	pthread_mutex_unlock(&mutex_memoria_fisica);

	int proxima_base_libre = 0;

	for (int i = 0; i < list_size(tabla_segmentos); i++)
	{
		pthread_mutex_lock(&mutex_memoria_fisica);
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

		pthread_mutex_unlock(&mutex_memoria_fisica);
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
	else if (strcmp(allocation_strategy, "WORST") == 0)
	{
		hueco_elegido = worst_fit(tamanio);
	}
	else
	{
		log_error(logger, "Estrategia de asignación desconocida: %s", allocation_strategy);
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
	t_segmento *nuevo_segmento = malloc(sizeof(t_segmento));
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

					if (bloque_asignado == -1)
					{
						log_error(logger, "No hay bloques libres en SWAP.");
						break;
					}

					int *p_bloque = malloc(sizeof(int));
					*p_bloque = bloque_asignado;
					list_add(swap_seg->bloques, p_bloque);

					char *datos_bloque = malloc(tamanio_bloque_swap);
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
					sem_wait(&sem_respuesta_swap);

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

	list_destroy_and_destroy_elements(paquete, free);
}

void des_suspender_proceso()
{
	t_list *paquete = recibir_paquete(conexion_ks);
	int pid = *(int *)list_get(paquete, 0);

	t_proceso *proceso = obtener_proceso(pid);
	if (proceso != NULL && proceso->esta_en_swap)
	{
		for (int i = 0; i < list_size(proceso->tabla_swap_segmentos); i++)
		{
			t_swap_segmento *swap_seg = list_get(proceso->tabla_swap_segmentos, i);

			t_segmento *seg = buscar_segmento(proceso->contexto.segmentos, swap_seg->id_segmento);

			t_hueco *hueco = obtener_hueco_libre(seg->limite);
			if (hueco == NULL)
			{
				log_error(logger, "No se encontró un hueco para des-suspender el segmento %d", seg->id);
				return;
			}

			seg->base = hueco->base;
			eliminar_hueco(hueco->base, seg->limite);

			pthread_mutex_lock(&mutex_memoria_fisica);
			list_add(tabla_segmentos, seg);
			pthread_mutex_unlock(&mutex_memoria_fisica);

			int offset_contenido = 0;
			for (int b = 0; b < list_size(swap_seg->bloques); b++)
			{
				int bloque = *(int *)list_get(swap_seg->bloques, b);

				t_paquete *paq_swap = crear_paquete(LEER_BLOQUE);
				agregar_a_paquete(paq_swap, &bloque, sizeof(int));
				enviar_paquete(paq_swap, conexion_swap);
				eliminar_paquete(paq_swap);

				int bytes_a_escribir = tamanio_bloque_swap;
				if (offset_contenido + tamanio_bloque_swap > seg->limite)
				{
					bytes_a_escribir = seg->limite - offset_contenido;
				}

				sem_wait(&sem_respuesta_swap);
				pthread_mutex_lock(&mutex_memoria_fisica);
				escribir_contenido(seg->base + offset_contenido, bytes_a_escribir, buffer_lectura_swap);
				pthread_mutex_unlock(&mutex_memoria_fisica);
				free(buffer_lectura_swap);
				buffer_lectura_swap = NULL;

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
		log_info(logger, "## PID: %d - Proceso Des-Suspendido", pid);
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

void liberar_proceso(t_proceso *proceso)
{
	// Si el proceso esta en swap, liberamos los bloques de swap
	if (proceso->esta_en_swap)
	{
		for (int i = 0; i < list_size(proceso->tabla_swap_segmentos); i++)
		{
			t_swap_segmento *swap_seg = list_get(proceso->tabla_swap_segmentos, i);
			
			// Limpiamos el bitmap de SWAP liberando los bloques que usaba el proceso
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
		list_destroy(proceso->tabla_swap_segmentos);
	}

	pthread_mutex_lock(&mutex_lista_procesos);
	for (int i = 0; i < list_size(lista_procesos); i++)
	{
		t_proceso *p = list_get(lista_procesos, i);
		if (p->pid == proceso->pid)
		{
			list_remove(lista_procesos, i);
			break;
		}
	}
	pthread_mutex_unlock(&mutex_lista_procesos);

	free(proceso);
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

	int pid = *(int *)list_get(paquete, 0);

	list_destroy_and_destroy_elements(paquete, free);

	t_proceso *proceso = obtener_proceso(pid);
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
}

void actualizar_registros(int pid, t_registros *registros_actualizados)
{
	t_proceso *proceso = obtener_proceso(pid);
	proceso->contexto.registros = *registros_actualizados;
}

void responder_instruccion(int conexion)
{
	t_list *paquete = recibir_paquete(conexion);
	int pid = *(int *)list_get(paquete, 0);
	uint32_t pc = *(uint32_t *)list_get(paquete, 1);

	char *instruccion = obtener_instruccion(pid, pc);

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
	log_error(logger, "Proceso PID: %d no encontrado", pid);
	pthread_mutex_unlock(&mutex_lista_procesos);
	return NULL;
}

char *obtener_instruccion(int pid, uint32_t pc)
{
	t_proceso *proceso = obtener_proceso(pid);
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

	t_memory_stick *ms = malloc(sizeof(t_memory_stick));
	ms->conexion = conex_ms;
	ms->tamanio = tamanio;
	ms->buffer_lectura = NULL;
	pthread_mutex_init(&ms->mutex_ms, NULL);
	sem_init(&ms->sem_lectura, 0, 0);

	pthread_mutex_lock(&mutex_memoria_fisica);

	ms->direccion_fisica = obtener_direccion_fisica();

	actualizar_hueco(ms->direccion_fisica, tamanio);

	list_add(lista_memory_sticks, ms);

	notificar_aumento_memoria();

	pthread_mutex_unlock(&mutex_memoria_fisica);

	log_info(logger, "## Memory Stick de %d bytes Conectada", tamanio);

	list_destroy_and_destroy_elements(datos_memory_stick, free);
	free(conexion);

	recibir_operaciones_ms(ms);

	return NULL;
}

void notificar_aumento_memoria()
{
	t_paquete *paquete = crear_paquete(AUMENTO_MEMORIA);
	enviar_paquete(paquete, conexion_ks);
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

void recibir_operaciones_ms(t_memory_stick *ms)
{
	while (1)
	{
		int cod_op = recibir_operacion(ms->conexion);

		switch (cod_op)
		{
		case CONFIRMACION_LECTURA:
		{
			t_list *paq_resp = recibir_paquete(ms->conexion);
			char *contenido = (char *)list_get(paq_resp, 0);
			int tamanio_leido = *(int *)list_get(paq_resp, 1);

			ms->buffer_lectura = realloc(ms->buffer_lectura, tamanio_leido);
			memcpy(ms->buffer_lectura, contenido, tamanio_leido);
			sem_post(&ms->sem_lectura);

			list_destroy_and_destroy_elements(paq_resp, free);
			break;
		}
		case CONFIRMACION_ESCRITURA:
			sem_post(&sem_escritura_ms);
			break;
		default:
			log_error(logger, "MS se ha desconectado");

			notificar_memoria_corrupta();

			pthread_mutex_lock(&mutex_memoria_fisica);

			list_remove_element(lista_memory_sticks, ms);
			free(ms);

			pthread_mutex_unlock(&mutex_memoria_fisica);

			close(ms->conexion);
			return;
		}
	}
}

void notificar_memoria_corrupta()
{
	t_paquete *paquete = crear_paquete(MEMORIA_CORRUPTA);
	enviar_paquete(paquete, conexion_ks);
	eliminar_paquete(paquete);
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
			t_list *paq_resp = recibir_paquete(conexion_swap);
			list_destroy_and_destroy_elements(paq_resp, free);
			sem_post(&sem_respuesta_swap);
			break;
		}
		case LECTURA_EXITOSA:
		{
			t_list *paq_resp = recibir_paquete(conexion_swap);
			buffer_lectura_swap = (char *)list_get(paq_resp, 0);
			list_destroy(paq_resp);
			sem_post(&sem_respuesta_swap);
			break;
		}
		default:
			log_error(logger, "SWAP se ha desconectado");
			close(conexion_swap);
			return;
			break;
		}
	}
}

/*
TODO:
1. Simulación de Delays Obligatorios
El enunciado define explícitamente parámetros en el archivo de configuración para simular los tiempos de hardware. 
En tu código actual, los estás leyendo pero no los estás aplicando:

INSTRUCTION_DELAY: En responder_instruccion, debes meter un retardo (usando usleep o similar) antes de contestar a la CPU. 
El enunciado dice: "Tiempo en milisegundos que se debe esperar antes de contestar una petición de instrucción".

COMPACTION_DELAY: En tu función compactar(), ordenas los segmentos y reacomodas la memoria instantáneamente. 
Te falta simular el tiempo que tarda el hardware en mover esos bloques físicos antes de darla por finalizada.
*/