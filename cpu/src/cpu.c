// CPU - fragui

#include "cpu.h"

int main(int argc, char *argv[])
{

	error_argumentos(argc, 2);

	char *archivo_config = argv[1];
	id_cpu = atoi(argv[2]);

	config_cpu = procesar_config(archivo_config);
	t_log_level log_level = procesar_log_level(config_cpu);

	// cada CPU tiene su propio archivo log independiente
	char *archivo_log = string_from_format("cpu%d.log", id_cpu);
	char *nombre_modulo = string_from_format("CPU%d", id_cpu);

	logger = iniciar_logger(archivo_log, nombre_modulo, log_level);
	free(archivo_log);
	free(nombre_modulo);

	pthread_mutex_init(&mutex_cpu, NULL);

	tabla_memory_sticks = list_create();
	pthread_mutex_init(&mutex_conexiones_ms, NULL);

	tabla_segmentos_actual = list_create();
	pthread_mutex_init(&mutex_tabla_segmentos, NULL);

	conexion_kernel_memory = conectar_con_modulo("IP_KERNEL_MEMORY", "PUERTO_KERNEL_MEMORY", config_cpu);
	conexion_nuevos_memory_sticks = conectar_con_modulo("IP_KERNEL_MEMORY", "PUERTO_NUEVOS_MEMORY_STICKS", config_cpu);
	conexion_kernel_scheduler = conectar_con_modulo("IP_KERNEL_SCHEDULER", "PUERTO_KERNEL_SCHEDULER", config_cpu);
	conexion_interrupciones = conectar_con_modulo("IP_KERNEL_SCHEDULER", "PUERTO_INTERRUPCIONES", config_cpu);
	log_debug(logger, "CPU %d conectada y esperando", id_cpu);

	handshake(conexion_kernel_memory);
	handshake(conexion_nuevos_memory_sticks);
	recibir_tamanio_maximo_segmento();
	recibir_memory_sticks();
	handshake(conexion_kernel_scheduler);
	handshake(conexion_interrupciones);

	
	pthread_t hilo_nuevos_memory_sticks;
	pthread_create(&hilo_nuevos_memory_sticks, NULL, escuchar_nuevos_memory_sticks, &conexion_nuevos_memory_sticks);
	pthread_detach(hilo_nuevos_memory_sticks);

	pthread_t hilo_interrupciones;
	pthread_create(&hilo_interrupciones, NULL, escuchar_interrupciones, &conexion_interrupciones);
	pthread_detach(hilo_interrupciones);

	ciclo_principal();

	pthread_mutex_destroy(&mutex_cpu);
	pthread_mutex_destroy(&mutex_tabla_segmentos);
	pthread_mutex_destroy(&mutex_conexiones_ms);
	list_destroy_and_destroy_elements(tabla_segmentos_actual, destruir_segmento);
	list_destroy_and_destroy_elements(tabla_memory_sticks, destruir_conexion_ms);
	// liberar_conexion(conexion_kernel_memory);
	// liberar_conexion(conexion_kernel_scheduler);
	// liberar_conexion(conexion_nuevos_memory_sticks);
	// liberar_conexion(conexion_memory_stick);
	// liberar_conexion(conexion_interrupciones);
	log_destroy(logger);
	config_destroy(config_cpu);

	return 0;
}

void handshake(int conexion)
{
	t_paquete *paquete = crear_paquete(HANDSHAKE_CPU);
	agregar_a_paquete(paquete, &id_cpu, sizeof(int));
	enviar_paquete(paquete, conexion);
	eliminar_paquete(paquete);
}

void recibir_tamanio_maximo_segmento()
{
	int cod_op = recibir_operacion(conexion_kernel_memory);

	if (cod_op == TAM_MAX_SEGMENTO)
	{
		t_list *paquete = recibir_paquete(conexion_kernel_memory);
		tamanio_maximo_segmento = *(uint32_t *)list_get(paquete, 0);

		list_destroy_and_destroy_elements(paquete, free);
	}
	else
	{
		log_error(logger, "Error: Se esperaba TAM_MAX_SEGMENTO, se recibió: %d", cod_op);
		return;
	}
}

void recibir_memory_sticks() 
{
	int cod_op = recibir_operacion(conexion_kernel_memory);
	if (cod_op == LISTA_MEMORY_STICKS)
    {
        t_list *paquete_ms = recibir_paquete(conexion_kernel_memory);
        
        int i = 0;
        int cantidad_ms = list_size(paquete_ms) / 5; 
        
        for(int j = 0; j < cantidad_ms; j++)
        {
            t_memory_stick *ms = malloc(sizeof(t_memory_stick));
            ms->id = *(int *)list_get(paquete_ms, i++);
            ms->base_fisica_global = *(int *)list_get(paquete_ms, i++);
            ms->tamanio = *(int *)list_get(paquete_ms, i++);
            
            char *ip = (char *)list_get(paquete_ms, i++);
            char *puerto = (char *)list_get(paquete_ms, i++);
            ms->ip = string_duplicate(ip);
            ms->puerto = string_duplicate(puerto);
			int socket = crear_conexion(ms->ip, ms->puerto);
            ms->socket = socket;

			handshake(socket);
            
            list_add(tabla_memory_sticks, ms);
            log_debug(logger, "Memory Stick %d agregado (Base: %d, Tamaño: %d)", ms->id, ms->base_fisica_global, ms->tamanio);
        }
        list_destroy_and_destroy_elements(paquete_ms, free);
    }
    else
    {
        log_error(logger, "Error en handshake: Se esperaba LISTA_MEMORY_STICKS, se recibió: %d", cod_op);
        return;
    }
}

void destruir_segmento(void *elemento)
{
	t_segmento_cpu *seg = (t_segmento_cpu *)elemento;
	free(seg);
}

void destruir_conexion_ms(void *elemento)
{
	t_memory_stick *conexion = (t_memory_stick *)elemento;
	free(conexion->ip);
	free(conexion->puerto);
	free(conexion);
}

void informar_disponibilidad_cpu()
{
	t_paquete *paquete = crear_paquete(CPU_DISPONIBLE);
	agregar_a_paquete(paquete, &id_cpu, sizeof(int));
	enviar_paquete(paquete, conexion_kernel_scheduler);
	eliminar_paquete(paquete);

}

void *escuchar_nuevos_memory_sticks(void *arg)
{
	int conexion = *(int *)arg;
	while(1)
	{
		int cod_op = recibir_operacion(conexion);
		if(cod_op == NUEVO_MEMORY_STICK)
		{
			t_list *paquete = recibir_paquete(conexion);
			t_memory_stick *ms = malloc(sizeof(t_memory_stick));
			ms->id = *(int *)list_get(paquete, 0);
			ms->base_fisica_global = *(int *)list_get(paquete, 1);
			ms->tamanio = *(int *)list_get(paquete, 2);
			
			char *ip = (char *)list_get(paquete, 3);
			char *puerto = (char *)list_get(paquete, 4);
			ms->ip = string_duplicate(ip);
			ms->puerto = string_duplicate(puerto);
			int socket = crear_conexion(ms->ip, ms->puerto); 
			ms->socket = socket;

			handshake(socket);
			
			pthread_mutex_lock(&mutex_conexiones_ms);
			list_add(tabla_memory_sticks, ms);
			pthread_mutex_unlock(&mutex_conexiones_ms);

			log_debug(logger, "Memory Stick %d agregado (Base: %d, Tamaño: %d)", ms->id, ms->base_fisica_global, ms->tamanio);
			list_destroy_and_destroy_elements(paquete, free);
		}
		else
		{
			log_error(logger, "Error en canal de nuevos Memory Sticks: Se esperaba NUEVO_MEMORY_STICK, se recibió: %d", cod_op);
			return NULL;
		}
	}
}

char* obtener_nombre_interrupcion(op_code motivo)
{
    switch (motivo)
    {
        case FIN_QUANTUM: 
            return "FIN_QUANTUM";
        case DESALOJO_COMPACTACION: 
            return "DESALOJO_COMPACTACION";
        case DESALOJO_POR_PRIORIDAD: 
            return "DESALOJO_POR_PRIORIDAD";
        default: 
            return "DESCONOCIDO";
    }
}

void *escuchar_interrupciones(void *arg)
{
	int conexion = *(int *)arg;

	while (1)
	{
		int cod_op = recibir_operacion(conexion);

		switch (cod_op)
		{
		case INTERRUPCION:
			t_list *paquete_interrupcion = recibir_paquete(conexion);
			int pid_recibido = *(int *)list_get(paquete_interrupcion, 0);
			op_code motivo = *(op_code *)list_get(paquete_interrupcion, 1);

			pthread_mutex_lock(&mutex_cpu);
			if (pid_en_ejecucion == pid_recibido)
			{
				interrupcion_pendiente = true;
				motivo_actual_interrupcion = motivo;
			}
			pthread_mutex_unlock(&mutex_cpu);

			list_destroy_and_destroy_elements(paquete_interrupcion, free);
			break;
		case -1:
		case 0:
			log_error(logger, "Se perdió la conexión con el puerto de interrupciones.");
			pthread_mutex_lock(&mutex_cpu);
			cpu_activa = false;
			pthread_mutex_unlock(&mutex_cpu);

			return NULL;
		default:
			log_warning(logger, "Operación desconocida del canal de interrupciones.");
			break;
		}
	}
	return NULL;
}

void recibir_contexto_ejecucion(t_registros *registros_a_actualizar)
{
	t_list *contexto = recibir_paquete(conexion_kernel_memory);

	t_registros *registros_recibidos = list_get(contexto, 0);
	*registros_a_actualizar = *registros_recibidos;

	pthread_mutex_lock(&mutex_tabla_segmentos);
	list_clean_and_destroy_elements(tabla_segmentos_actual, destruir_segmento);

	int cant_segmentos = *(int *)list_get(contexto, 1);

	for (int i = 0; i < cant_segmentos; i++)
	{
		t_segmento *seg_km = list_get(contexto, 2 + i);

		t_segmento_cpu *nuevo_seg_cpu = malloc(sizeof(t_segmento_cpu));
		nuevo_seg_cpu->id = seg_km->id;
		nuevo_seg_cpu->base_fisica = seg_km->base;
		nuevo_seg_cpu->tamanio = seg_km->limite;

		list_add(tabla_segmentos_actual, nuevo_seg_cpu);
	}
	pthread_mutex_unlock(&mutex_tabla_segmentos);

	list_destroy_and_destroy_elements(contexto, free);
}

void solicitar_contexto_ejecucion(int pid)
{
	t_paquete *paquete = crear_paquete(SOLICITUD_CONTEXTO_EJECUCION);
	agregar_a_paquete(paquete, &pid, sizeof(int));
	enviar_paquete(paquete, conexion_kernel_memory);
	eliminar_paquete(paquete);


	int cod_op = recibir_operacion(conexion_kernel_memory);
	if (cod_op == RESPUESTA_CONTEXTO_EJECUCION)
	{
		recibir_contexto_ejecucion(&registros);
	}
}

char *etapa_fetch_instruccion(int pid, uint32_t pc)
{
	log_info(logger, "## PID: %d - FETCH - Program Counter: %u", pid, pc);
	t_paquete *paquete = crear_paquete(SOLICITUD_INSTRUCCION);
	agregar_a_paquete(paquete, &pid, sizeof(int));
	agregar_a_paquete(paquete, &pc, sizeof(uint32_t));
	enviar_paquete(paquete, conexion_kernel_memory);
	eliminar_paquete(paquete);


	int cod_op = recibir_operacion(conexion_kernel_memory);
	if (cod_op == RESPUESTA_INSTRUCCION)
	{
		t_list *paquete_recibido = recibir_paquete(conexion_kernel_memory);
		char *instruccion = (char *)list_get(paquete_recibido, 0);

		list_destroy(paquete_recibido);
		return instruccion;
	}
	else
	{
		log_error(logger, "PID %d - FETCH - No se recibió la instrucción correctamente", pid);
		return NULL;
	}
}

cod_instruccion obtener_instruccion(char *operacion)
{
	if (strcmp(operacion, "NOOP") == 0)
		return NOOP;
	if (strcmp(operacion, "SET") == 0)
		return SET;
	if (strcmp(operacion, "MOV_IN") == 0)
		return MOV_IN;
	if (strcmp(operacion, "MOV_OUT") == 0)
		return MOV_OUT;
	if (strcmp(operacion, "SUM") == 0)
		return SUM;
	if (strcmp(operacion, "SUB") == 0)
		return SUB;
	if (strcmp(operacion, "JNZ") == 0)
		return JNZ;
	if (strcmp(operacion, "COPY_MEM") == 0)
		return COPY_MEM;
	if (strcmp(operacion, "MUTEX_CREATE") == 0)
		return MUTEX_CREATE;
	if (strcmp(operacion, "MUTEX_LOCK") == 0)
		return MUTEX_LOCK;
	if (strcmp(operacion, "MUTEX_UNLOCK") == 0)
		return MUTEX_UNLOCK;
	if (strcmp(operacion, "MEM_ALLOC") == 0)
		return MEM_ALLOC;
	if (strcmp(operacion, "MEM_FREE") == 0)
		return MEM_FREE;
	if (strcmp(operacion, "SLEEP") == 0)
		return SLEEP;
	if (strcmp(operacion, "STDOUT") == 0)
		return STDOUT;
	if (strcmp(operacion, "STDIN") == 0)
		return STDIN;
	if (strcmp(operacion, "INIT_PROC") == 0)
		return INIT_PROC;
	if (strcmp(operacion, "EXIT") == 0)
		return EXIT;

	log_error(logger, "Instrucción no reconocida: %s", operacion);
	return ERROR;
}

char **etapa_decode_instruccion(char *instruccion, cod_instruccion *instruccion_code)
{
	char **instruccion_parseada = string_split(instruccion, " ");
	// al parsear la instruccion, se separa la orden de los argumentos de la instruccion
	// se usa char** debido a que cada argumento que se mete en el array de string_split es un char*
	char *operacion = instruccion_parseada[0];
	// el primer elemento de la instruccion parseada va a ser la operacion a ejecutar
	*instruccion_code = obtener_instruccion(operacion);
	return instruccion_parseada;
}

uint32_t leer_registro(char *nombre_registro)
{
	if (strcmp(nombre_registro, "PC") == 0)
		return registros.pc;
	if (strcmp(nombre_registro, "AX") == 0)
		return (uint32_t)registros.ax;
	if (strcmp(nombre_registro, "BX") == 0)
		return (uint32_t)registros.bx;
	if (strcmp(nombre_registro, "CX") == 0)
		return (uint32_t)registros.cx;
	if (strcmp(nombre_registro, "DX") == 0)
		return (uint32_t)registros.dx;
	if (strcmp(nombre_registro, "EAX") == 0)
		return registros.eax;
	if (strcmp(nombre_registro, "EBX") == 0)
		return registros.ebx;
	if (strcmp(nombre_registro, "ECX") == 0)
		return registros.ecx;
	if (strcmp(nombre_registro, "EDX") == 0)
		return registros.edx;
	if (strcmp(nombre_registro, "SI") == 0)
		return registros.si;
	if (strcmp(nombre_registro, "DI") == 0)
		return registros.di;
	return 0;
}

void escribir_registro(char *nombre_registro, uint32_t valor)
{
	if (strcmp(nombre_registro, "PC") == 0)
		registros.pc = valor;
	else if (strcmp(nombre_registro, "AX") == 0)
		registros.ax = (uint8_t)valor;
	else if (strcmp(nombre_registro, "BX") == 0)
		registros.bx = (uint8_t)valor;
	else if (strcmp(nombre_registro, "CX") == 0)
		registros.cx = (uint8_t)valor;
	else if (strcmp(nombre_registro, "DX") == 0)
		registros.dx = (uint8_t)valor;
	else if (strcmp(nombre_registro, "EAX") == 0)
		registros.eax = valor;
	else if (strcmp(nombre_registro, "EBX") == 0)
		registros.ebx = valor;
	else if (strcmp(nombre_registro, "ECX") == 0)
		registros.ecx = valor;
	else if (strcmp(nombre_registro, "EDX") == 0)
		registros.edx = valor;
	else if (strcmp(nombre_registro, "SI") == 0)
		registros.si = valor;
	else if (strcmp(nombre_registro, "DI") == 0)
		registros.di = valor;
}

void ejecutar_instruccion_set(char *registro, char *valor)
{
	uint32_t numero = (uint32_t)atoi(valor);
	escribir_registro(registro, numero);
}

void ejecutar_instruccion_sum(char *registro_destino, char *registro_origen)
{
	uint32_t valor_destino = leer_registro(registro_destino);
	uint32_t valor_origen = leer_registro(registro_origen);

	escribir_registro(registro_destino, valor_destino + valor_origen);
}

void ejecutar_instruccion_sub(char *registro_destino, char *registro_origen)
{
	uint32_t valor_destino = leer_registro(registro_destino);
	uint32_t valor_origen = leer_registro(registro_origen);

	escribir_registro(registro_destino, valor_destino - valor_origen);
}

bool ejecutar_instruccion_jnz(char *registro, char *instruccion)
{
	if (leer_registro(registro) != 0)
	{
		registros.pc = (uint32_t)atoi(instruccion);
		return true;
	}
	return false;
}

int obtener_socket_memory_stick(t_memory_stick *memory_stick)
{
	// 1. Bloqueamos el mutex desde el principio para evitar condiciones de carrera
	pthread_mutex_lock(&mutex_conexiones_ms);

	// Si ya nos conectamos previamente, devolvemos el socket existente
	if (memory_stick->socket != -1)
	{
		pthread_mutex_unlock(&mutex_conexiones_ms);
		return memory_stick->socket;
	}

	// 2. Inyectamos los valores dinámicos al config de la CPU con claves temporales
	config_set_value(config_cpu, "TEMP_MS_IP", memory_stick->ip);
	config_set_value(config_cpu, "TEMP_MS_PUERTO", memory_stick->puerto);

	int nuevo_socket = conectar_con_modulo("TEMP_MS_IP", "TEMP_MS_PUERTO", config_cpu);

	if (nuevo_socket >= 0)
	{
		// 4. Enviamos el paquete de Handshake usando la función que ya tenés en cpu.c
		// Esto le envía al MS el paquete completo con el id_cpu que necesita para su log.
		handshake(nuevo_socket);

		// Guardamos el socket para re-usarlo en las próximas instrucciones
		memory_stick->socket = nuevo_socket;

		log_debug(logger, "Conexión establecida con Memory Stick en %s:%s", 
				  memory_stick->ip, memory_stick->puerto);
	}
	else
	{
		log_error(logger, "Error al conectar con Memory Stick en %s:%s", 
				  memory_stick->ip, memory_stick->puerto);
	}

	pthread_mutex_unlock(&mutex_conexiones_ms);

	return nuevo_socket;
}

int obtener_tamanio_registro(char *nombre_registro)
{
	if (strcmp(nombre_registro, "AX") == 0 || strcmp(nombre_registro, "BX") == 0 ||
		strcmp(nombre_registro, "CX") == 0 || strcmp(nombre_registro, "DX") == 0)
		return 1;
	return 4; // EAX, EBX, ECX, EDX, SI, DI, PC
}


t_segmento_cpu *buscar_segmento(int num_segmento)
{
	pthread_mutex_lock(&mutex_tabla_segmentos);
	for (int i = 0; i < list_size(tabla_segmentos_actual); i++)
	{
		t_segmento_cpu *segmento = list_get(tabla_segmentos_actual, i);
		if (segmento->id == num_segmento)
		{
			pthread_mutex_unlock(&mutex_tabla_segmentos);
			return segmento;
		}
	}
	pthread_mutex_unlock(&mutex_tabla_segmentos);
	return NULL;
}

t_memory_stick *buscar_memory_stick(int direccion_fisica_global)
{
	for (int i = 0; i < list_size(tabla_memory_sticks); i++)
	{
		t_memory_stick *memory_stick = list_get(tabla_memory_sticks, i);
		if (direccion_fisica_global >= memory_stick->base_fisica_global &&
			direccion_fisica_global < (memory_stick->base_fisica_global + memory_stick->tamanio))
		{
			return memory_stick;
		}
	}
	return NULL;
}

bool mmu_leer_memoria(int direccion_logica, int tamanio_a_leer, void *contenido_destino)
{
	int num_segmento = direccion_logica / (int)tamanio_maximo_segmento;
	int desplazamiento_segmento = direccion_logica % (int)tamanio_maximo_segmento;

	t_segmento_cpu *segmento = buscar_segmento(num_segmento);

	if (segmento == NULL)
	{
		log_error(logger, "Error: Segmento %u no encontrado para la dirección lógica %u", num_segmento, direccion_logica);
		return false;
	}

	if ((desplazamiento_segmento + tamanio_a_leer) > segmento->tamanio)
	{
		log_debug(logger, "SEG_FAULT en lectura. Dirección Lógica: %u", direccion_logica);
		enviar_contexto_ejecucion(pid_en_ejecucion);
		devolver_pid(pid_en_ejecucion, SEG_FAULT);
		return false;
	}

	int direccion_fisica_global = segmento->base_fisica + desplazamiento_segmento;
	int bytes_restantes = tamanio_a_leer;
	int bytes_procesados = 0;

	while (bytes_restantes > 0)
	{
		t_memory_stick *memory_stick = buscar_memory_stick(direccion_fisica_global);

		if (memory_stick == NULL)
		{
			log_error(logger, "Dirección Física %u fuera de rango de Memory Sticks", direccion_fisica_global);
			return false;
		}

		int bytes_disponibles_en_ms = (memory_stick->tamanio + memory_stick->base_fisica_global) - direccion_fisica_global;

		int bytes_a_leer;
		if (bytes_restantes < bytes_disponibles_en_ms)
		{
			bytes_a_leer = bytes_restantes;
		}
		else
		{
			bytes_a_leer = bytes_disponibles_en_ms;
		}

		// int socket_ms = obtener_socket_memory_stick(memory_stick);
		// if (socket_ms == -1)
		// 	return false;

		// void *contenido_leido = pedir_lectura_memory_stick(socket_ms, direccion_fisica_global, bytes_a_leer);

		int direccion_local = direccion_fisica_global - memory_stick->base_fisica_global;
		void *contenido_leido = pedir_lectura_memory_stick(memory_stick->socket, direccion_local, bytes_a_leer);

		if (contenido_leido == NULL)
			return false;

		memcpy((uint8_t *)contenido_destino + bytes_procesados, contenido_leido, bytes_a_leer);

		free(contenido_leido);

		bytes_restantes -= bytes_a_leer;
		direccion_fisica_global += bytes_a_leer;
		bytes_procesados += bytes_a_leer;
	}

	uint32_t valor_leido = 0;
	if (tamanio_a_leer == 1) {
		valor_leido = (uint32_t)(*(uint8_t *)contenido_destino);
	} else if (tamanio_a_leer == 4) {
		valor_leido = *(uint32_t *)contenido_destino;
	}
	
	int dir_inicial = segmento->base_fisica + desplazamiento_segmento;
	log_info(logger, "PID: %d - Acción: LEER - Dirección Física: %d - Valor: %u", pid_en_ejecucion, dir_inicial, valor_leido);

	return true;
}

bool mmu_escribir_memoria(int direccion_logica, int tamanio_a_escribir, void *contenido_a_escribir)
{
	int num_segmento = direccion_logica / (int)tamanio_maximo_segmento;
	int desplazamiento_segmento = direccion_logica % (int)tamanio_maximo_segmento;

	t_segmento_cpu *segmento = buscar_segmento(num_segmento);

	if (segmento == NULL)
	{
		log_error(logger, "Segmento %d no encontrado para la dirección lógica %d", num_segmento, direccion_logica);
		return false;
	}

	if ((desplazamiento_segmento + tamanio_a_escribir) > segmento->tamanio)
	{
		log_debug(logger, "SEG_FAULT en escritura. Dirección Lógica: %d", direccion_logica);
		enviar_contexto_ejecucion(pid_en_ejecucion);
		devolver_pid(pid_en_ejecucion, SEG_FAULT);
		return false;
	}

	int direccion_fisica_global = segmento->base_fisica + desplazamiento_segmento;

	/* Codigo nuevo
	t_paquete *paquete_nuevo = crear_paquete(SOLICITUD_ESCRITURA_MEMORIA);
	agregar_a_paquete(paquete_nuevo, &pid_en_ejecucion, sizeof(int));
	agregar_a_paquete(paquete_nuevo, &direccion_fisica_global, sizeof(int));
	agregar_a_paquete(paquete_nuevo, &tamanio_a_escribir, sizeof(int));
	agregar_a_paquete(paquete_nuevo, contenido_a_escribir, tamanio_a_escribir);
	enviar_paquete(paquete_nuevo, conexion_kernel_memory);

	eliminar_paquete(paquete_nuevo);

	int op_code = recibir_operacion(conexion_kernel_memory);
	t_list *paquete_recibido = recibir_paquete(conexion_kernel_memory);
	int pid = *(int*)list_get(paquete_recibido, 0);

	if (op_code != CONFIRMACION_ESCRITURA || pid != pid_en_ejecucion)
	{
		log_error(logger, "No se pudo escribir en memoria");
		list_destroy_and_destroy_elements(paquete_recibido, free);
		return false;
	}

	list_destroy_and_destroy_elements(paquete_recibido, free);
	*/
	int bytes_restantes = tamanio_a_escribir;
	int bytes_procesados = 0;

	while (bytes_restantes > 0)
	{
		t_memory_stick *memory_stick = buscar_memory_stick(direccion_fisica_global);

		if (memory_stick == NULL)
		{
			log_error(logger, "Dirección Física %d fuera de rango de Memory Sticks", direccion_fisica_global);
			return false;
		}

		int bytes_disponibles_en_ms = (memory_stick->tamanio + memory_stick->base_fisica_global) - direccion_fisica_global;

		int bytes_a_escribir;
		if (bytes_restantes < bytes_disponibles_en_ms)
		{
			bytes_a_escribir = bytes_restantes;
		}
		else
		{
			bytes_a_escribir = bytes_disponibles_en_ms;
		}

		// Establece (o recupera) la conexión directa con el MS específico
		// int socket_ms = obtener_socket_memory_stick(memory_stick);
		// if (socket_ms == -1)
		// 	return false;

		void *fragmento_a_escribir = (uint8_t *)contenido_a_escribir + bytes_procesados;

		// Envía el paquete SOLICITUD_ESCRITURA_MEMORIA directo al puerto del MS
		// bool escritura_exitosa = pedir_escritura_memory_stick(socket_ms, direccion_fisica_global, bytes_a_escribir, fragmento_a_escribir);

		int direccion_local = direccion_fisica_global - memory_stick->base_fisica_global;
		bool escritura_exitosa = pedir_escritura_memory_stick(memory_stick->socket, direccion_local, bytes_a_escribir, fragmento_a_escribir);

		if (!escritura_exitosa)
			return false;

		bytes_restantes -= bytes_a_escribir;
		direccion_fisica_global += bytes_a_escribir;
		bytes_procesados += bytes_a_escribir;
	}

	uint32_t valor_escrito = 0;
	if (tamanio_a_escribir == 1) {
		valor_escrito = (uint32_t)(*(uint8_t *)contenido_a_escribir);
	} else if (tamanio_a_escribir == 4) {
		valor_escrito = *(uint32_t *)contenido_a_escribir;
	}

	int dir_inicial = segmento->base_fisica + desplazamiento_segmento;
	log_info(logger, "PID: %d - Acción: ESCRIBIR - Dirección Física: %d - Valor: %u", pid_en_ejecucion, dir_inicial, valor_escrito);

	return true;
	// int bytes_restantes = tamanio_a_escribir;
	// int bytes_procesados = 0;

	// while (bytes_restantes > 0)
	// {
	// 	t_memory_stick *memory_stick = buscar_memory_stick(direccion_fisica_global);

	// 	if (memory_stick == NULL)
	// 	{
	// 		log_error(logger, "Dirección Física %d fuera de rango de Memory Sticks", direccion_fisica_global);
	// 		return false;
	// 	}

	// 	int bytes_disponibles_en_ms = (memory_stick->tamanio + memory_stick->base_fisica_global) - direccion_fisica_global;

	// 	int bytes_a_escribir;
	// 	if (bytes_restantes < bytes_disponibles_en_ms)
	// 	{
	// 		bytes_a_escribir = bytes_restantes;
	// 	}
	// 	else
	// 	{
	// 		bytes_a_escribir = bytes_disponibles_en_ms;
	// 	}

	// 	int socket_ms = obtener_socket_memory_stick(memory_stick);
	// 	if (socket_ms == -1)
	// 		return false;

	// 	void *fragmento_a_escribir = (uint8_t *)contenido_a_escribir + bytes_procesados;

	// 	bool escritura_exitosa = pedir_escritura_memory_stick(socket_ms, direccion_fisica_global, bytes_a_escribir, fragmento_a_escribir);

	// 	if (!escritura_exitosa)
	// 		return false;

	// 	log_info(logger, "PID: %d - Acción: ESCRIBIR - Dirección Física: %d Valor: %d",
	// 			 pid_en_ejecucion, direccion_fisica_global, bytes_a_escribir);

	// 	bytes_restantes -= bytes_a_escribir;
	// 	direccion_fisica_global += bytes_a_escribir;
	// 	bytes_procesados += bytes_a_escribir;
	// }

}

bool ejecutar_instruccion_mov_in(char *registro_datos)
{
	int direccion_logica = (int)leer_registro("SI");
	int tamanio = obtener_tamanio_registro(registro_datos);
	uint32_t contenido_leido = 0;

	if (mmu_leer_memoria(direccion_logica, tamanio, &contenido_leido))
	{
		escribir_registro(registro_datos, contenido_leido);
		return true;
	}

	return false;
}

bool ejecutar_instruccion_mov_out(char *registro_datos)
{
	int direccion_logica = (int)leer_registro("DI");
	int tamanio = obtener_tamanio_registro(registro_datos);
	uint32_t contenido_a_escribir = leer_registro(registro_datos);
	if (mmu_escribir_memoria(direccion_logica, tamanio, &contenido_a_escribir))
	{
		return true;
	}

	return false;
}

bool ejecutar_instruccion_copy_mem(char *registro_tamanio)
{
	int direccion_logica_origen = (int)leer_registro("SI");
	int direccion_logica_destino = (int)leer_registro("DI");
	int tamanio_a_copiar = (int)leer_registro(registro_tamanio);

	void *contenido_a_copiar = malloc(tamanio_a_copiar);

	if (!mmu_leer_memoria(direccion_logica_origen, tamanio_a_copiar, contenido_a_copiar))
	{
		free(contenido_a_copiar);
		return false;
	}

	if (!mmu_escribir_memoria(direccion_logica_destino, tamanio_a_copiar, contenido_a_copiar))
	{
		free(contenido_a_copiar);
		return false;
	}

	free(contenido_a_copiar);
	return true;
}

void enviar_contexto_ejecucion(int pid)
{
	t_paquete *paquete = crear_paquete(ACTUALIZAR_CONTEXTO_EJECUCION);
	agregar_a_paquete(paquete, &pid, sizeof(int));
	agregar_a_paquete(paquete, &registros, sizeof(t_registros));
	enviar_paquete(paquete, conexion_kernel_memory);
	eliminar_paquete(paquete);


	int op_code = recibir_operacion(conexion_kernel_memory);
	if (op_code == OK_ACTUALIZAR_CONTEXTO_EJECUCION)
	{
		log_debug(logger, "El Kernel Memory actualizó el contexto de ejecución del PID %d", pid);
	}
}

void enviar_syscall(int pid, cod_instruccion syscall, char **instruccion_parseada)
{
	t_paquete *paquete = crear_paquete(SYSCALL);
	agregar_a_paquete(paquete, &syscall, sizeof(cod_instruccion));
	agregar_a_paquete(paquete, &pid, sizeof(int));
	switch (syscall)
	{
	case MUTEX_CREATE:
	case MUTEX_LOCK:
	case MUTEX_UNLOCK:
	{
		char *nombre_mutex = instruccion_parseada[1];
		int tamanio_nombre = strlen(nombre_mutex) + 1;
		agregar_a_paquete(paquete, nombre_mutex, tamanio_nombre);
		break;
	}
	case MEM_ALLOC:
	{
		int id_segmento_alloc = atoi(instruccion_parseada[1]);
		int tamanio_alloc = atoi(instruccion_parseada[2]);
		agregar_a_paquete(paquete, &id_segmento_alloc, sizeof(int));
		agregar_a_paquete(paquete, &tamanio_alloc, sizeof(int));
		break;
	}
	case MEM_FREE:
	{
		int id_segmento_free = atoi(instruccion_parseada[1]);
		agregar_a_paquete(paquete, &id_segmento_free, sizeof(int));
		break;
	}
	case SLEEP:
	{
		int tiempo = atoi(instruccion_parseada[1]);
		agregar_a_paquete(paquete, &tiempo, sizeof(int));
		break;
	}
	case STDOUT:
	case STDIN:
	{
		int direccion_logica = (int)leer_registro(instruccion_parseada[1]);
		int tamanio_io = (int)leer_registro(instruccion_parseada[2]);

		int num_segmento = direccion_logica / (int)tamanio_maximo_segmento;
		int desplazamiento_segmento = direccion_logica % (int)tamanio_maximo_segmento;
		t_segmento_cpu *segmento = buscar_segmento(num_segmento);
		
		int direccion_fisica = segmento->base_fisica + desplazamiento_segmento;

		agregar_a_paquete(paquete, &direccion_fisica, sizeof(int));
		agregar_a_paquete(paquete, &tamanio_io, sizeof(int));
		break;
	}
	case INIT_PROC:
	{
		char *path_archivo = instruccion_parseada[1];
		int prioridad = atoi(instruccion_parseada[2]);
		int tamanio_path_archivo = strlen(path_archivo) + 1;
		agregar_a_paquete(paquete, path_archivo, tamanio_path_archivo);
		agregar_a_paquete(paquete, &prioridad, sizeof(int));
		break;
	}
	case EXIT:
		break;
	default:
		break;
	}

	enviar_paquete(paquete, conexion_kernel_scheduler);
	eliminar_paquete(paquete);
}

void loggear_estado_registros(int pid)
{
	log_debug(logger, "PID: %d - Registros [PC: %u | AX: %u | BX: %u | CX: %u | DX: %u | EAX: %u | EBX: %u]",
			  pid,
			  registros.pc,
			  (uint32_t)registros.ax,
			  (uint32_t)registros.bx,
			  (uint32_t)registros.cx,
			  (uint32_t)registros.dx,
			  registros.eax,
			  registros.ebx);
}

bool etapa_execute_instruccion(char **instruccion_parseada, cod_instruccion instruccion_code, int pid, bool *pc_modificado)
{
	bool seguir_ejecutando = true;
	char *nombre_instruccion = instruccion_parseada[0];

	switch (instruccion_code)
	{
	case NOOP:
		log_info(logger, "## PID: %d  - Ejecutando: %s", pid, nombre_instruccion);
		break;
	case SET:
		log_info(logger, "## PID: %d  - Ejecutando: %s - %s %s", pid, nombre_instruccion, instruccion_parseada[1], instruccion_parseada[2]);
		ejecutar_instruccion_set(instruccion_parseada[1], instruccion_parseada[2]);
		break;
	case MOV_IN:
		log_info(logger, "## PID: %d  - Ejecutando: %s - %s", pid, nombre_instruccion, instruccion_parseada[1]);
		seguir_ejecutando = ejecutar_instruccion_mov_in(instruccion_parseada[1]);
		break;
	case MOV_OUT:
		log_info(logger, "## PID: %d  - Ejecutando: %s - %s", pid, nombre_instruccion, instruccion_parseada[1]);
		seguir_ejecutando = ejecutar_instruccion_mov_out(instruccion_parseada[1]);
		break;
	case SUM:
		log_info(logger, "## PID: %d  - Ejecutando: %s - %s %s", pid, nombre_instruccion, instruccion_parseada[1], instruccion_parseada[2]);
		ejecutar_instruccion_sum(instruccion_parseada[1], instruccion_parseada[2]);
		break;
	case SUB:
		log_info(logger, "## PID: %d  - Ejecutando: %s - %s %s", pid, nombre_instruccion, instruccion_parseada[1], instruccion_parseada[2]);
		ejecutar_instruccion_sub(instruccion_parseada[1], instruccion_parseada[2]);
		break;
	case JNZ:
		log_info(logger, "## PID: %d  - Ejecutando: %s - %s %s", pid, nombre_instruccion, instruccion_parseada[1], instruccion_parseada[2]);
		*pc_modificado = ejecutar_instruccion_jnz(instruccion_parseada[1], instruccion_parseada[2]);
		break;
	case COPY_MEM:
		log_info(logger, "## PID: %d  - Ejecutando: %s - %s", pid, nombre_instruccion, instruccion_parseada[1]);
		seguir_ejecutando = ejecutar_instruccion_copy_mem(instruccion_parseada[1]);
		break;

	// Syscalls con 1 parámetro
	case MUTEX_CREATE:
	case MUTEX_LOCK:
	case MUTEX_UNLOCK:
	case MEM_FREE:
	case SLEEP:
		log_info(logger, "## PID: %d  - Ejecutando: %s - %s", pid, nombre_instruccion, instruccion_parseada[1]);
		if (!(*pc_modificado)) {
			registros.pc++;
			*pc_modificado = true;
		}
		enviar_contexto_ejecucion(pid);
		enviar_syscall(pid, instruccion_code, instruccion_parseada);
		seguir_ejecutando = false;
		break;

	// Syscalls con 2 parámetros
	case MEM_ALLOC:
	case INIT_PROC:
		log_info(logger, "## PID: %d  - Ejecutando: %s - %s %s", pid, nombre_instruccion, instruccion_parseada[1], instruccion_parseada[2]);
		if (!(*pc_modificado)) {
			registros.pc++;
			*pc_modificado = true;
		}
		enviar_contexto_ejecucion(pid);
		enviar_syscall(pid, instruccion_code, instruccion_parseada);
		seguir_ejecutando = false;
		break;
	case STDOUT:
	case STDIN:
		log_info(logger, "## PID: %d  - Ejecutando: %s - %s %s", pid, nombre_instruccion, instruccion_parseada[1], instruccion_parseada[2]);
		
		int direccion_logica = (int)leer_registro(instruccion_parseada[1]);
		int tamanio_io = (int)leer_registro(instruccion_parseada[2]);
		int num_segmento = direccion_logica / (int)tamanio_maximo_segmento;
		int desplazamiento_segmento = direccion_logica % (int)tamanio_maximo_segmento;
		
		t_segmento_cpu *segmento = buscar_segmento(num_segmento);
		
		// Validamos el SEG_FAULT acá mismo
		if (segmento == NULL || (desplazamiento_segmento + tamanio_io) > segmento->tamanio)
		{
			log_debug(logger, "SEG_FAULT en %s. Dirección Lógica: %d", nombre_instruccion, direccion_logica);
			enviar_contexto_ejecucion(pid);
			devolver_pid(pid, SEG_FAULT);
			seguir_ejecutando = false;
			break;
		}

		if (!(*pc_modificado)) {
			registros.pc++;
			*pc_modificado = true;
		}
		enviar_contexto_ejecucion(pid);
		enviar_syscall(pid, instruccion_code, instruccion_parseada);
		seguir_ejecutando = false;
		break;

	// Syscalls sin parámetros
	case EXIT:
		log_info(logger, "## PID: %d  - Ejecutando: %s", pid, nombre_instruccion);
		if (!(*pc_modificado)) {
			registros.pc++;
			*pc_modificado = true;
		}
		enviar_contexto_ejecucion(pid);
		enviar_syscall(pid, instruccion_code, instruccion_parseada);
		seguir_ejecutando = false;
		break;
	case ERROR:
	default:
		log_error(logger, "PID: %d - Instrucción desconocida o inválida", pid);
		seguir_ejecutando = false;
		break;
	}
	return seguir_ejecutando;
}

op_code etapa_check_interruption(int pid)
{
	op_code motivo_desalojo = -1; // no hay interrupción

	pthread_mutex_lock(&mutex_cpu);
	if (interrupcion_pendiente && pid_en_ejecucion == pid)
	{
		log_info(logger, "## Interrupción recibida");
		log_debug(logger, "Atendiendo interrupción para PID %d con motivo: %s", pid, obtener_nombre_interrupcion(motivo_actual_interrupcion));
		motivo_desalojo = motivo_actual_interrupcion;
		interrupcion_pendiente = false;
	}
	pthread_mutex_unlock(&mutex_cpu);
	return motivo_desalojo;
}

void devolver_pid(int pid, op_code motivo)
{
	t_paquete *paquete = crear_paquete(motivo);
	agregar_a_paquete(paquete, &pid, sizeof(int));
	enviar_paquete(paquete, conexion_kernel_scheduler);
	eliminar_paquete(paquete);

}

void ejecutar_ciclo_instruccion(int pid, int check_interrupcion)
{
	bool proceso_ejecutando = true;
	if (check_interrupcion)
	{
		op_code motivo_desalojo = etapa_check_interruption(pid);
		if (motivo_desalojo != -1)
		{
			enviar_contexto_ejecucion(pid);
			devolver_pid(pid, motivo_desalojo);
			proceso_ejecutando = false;
			log_debug(logger, "Interrupción atendida y finalizada para PID %d. Proceso devuelto al Kernel Scheduler.", pid);
		}
	}

	while (proceso_ejecutando)
	{
		// 1 - Etapa FETCH
		char *instruccion = etapa_fetch_instruccion(pid, registros.pc);
		if (instruccion == NULL)
		{
			break;
		}

		// 2 - Etapa DECODE
		cod_instruccion instruccion_code;
		char **instruccion_parseada = etapa_decode_instruccion(instruccion, &instruccion_code);

		// 3 - Etapa EXECUTE
		// debido a que se debe actualizar el pc sumandole 1 siempre y cuando el pc no haya sido modificado por la instruccion a ejecutar, declaro un flag pc_modificado
		bool pc_modificado = false;
		proceso_ejecutando = etapa_execute_instruccion(instruccion_parseada, instruccion_code, pid, &pc_modificado);

		if (proceso_ejecutando)
		{
			loggear_estado_registros(pid);
		}
		if (proceso_ejecutando && !pc_modificado)
		{
			registros.pc++;
		}

		// 4 - Etapa CHECK INTERRUPTION
		op_code motivo_desalojo = etapa_check_interruption(pid);
		if (proceso_ejecutando && motivo_desalojo != -1)
		{
			enviar_contexto_ejecucion(pid);
			devolver_pid(pid, motivo_desalojo);
			proceso_ejecutando = false;
			log_debug(logger, "Interrupción atendida y finalizada para PID %d.", pid);
		}

		string_array_destroy(instruccion_parseada);
		free(instruccion);
	}
}

void ciclo_principal()
{
	informar_disponibilidad_cpu();

	while (1)
	{
		int cod_op = recibir_operacion(conexion_kernel_scheduler);

		pthread_mutex_lock(&mutex_cpu);
		if (!cpu_activa)
		{
			pthread_mutex_unlock(&mutex_cpu);
			log_warning(logger, "CPU %d desactivada", id_cpu);
			break;
		}
		pthread_mutex_unlock(&mutex_cpu);

		if (cod_op == EJECUTAR_PROCESO)
		{
			t_list *paquete_pid = recibir_paquete(conexion_kernel_scheduler);
			int pid = *(int *)list_get(paquete_pid, 0);
			int check_interrupcion = *(int *)list_get(paquete_pid, 1);
			list_destroy_and_destroy_elements(paquete_pid, free);

			log_debug(logger, "Orden recibida: Ejecutar PID %d", pid);

			pthread_mutex_lock(&mutex_cpu);
			pid_en_ejecucion = pid;
			interrupcion_pendiente = false;
			pthread_mutex_unlock(&mutex_cpu);

			solicitar_contexto_ejecucion(pid);

			ejecutar_ciclo_instruccion(pid, check_interrupcion);

			pthread_mutex_lock(&mutex_cpu);
			pid_en_ejecucion = -1;
			pthread_mutex_unlock(&mutex_cpu);
		}
		else
		{
			log_warning(logger, "Se recibió un código de operación distinto a EJECUTAR_PROCESO");
		}
	}
}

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