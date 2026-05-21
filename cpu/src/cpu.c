// CPU - fragui

#include "cpu.h"

int main(int argc, char *argv[])
{

	error_argumentos(argc, 2);

	t_config *config;
	char *archivo_config = argv[1];
	int id = atoi(argv[2]);

	config = procesar_config(archivo_config);
	t_log_level log_level = procesar_log_level(config);

	// cada CPU tiene su propio archivo log independiente
	char *archivo_log = string_from_format("cpu%d.log", id);
	char *nombre_modulo = string_from_format("CPU%d", id);

	logger = iniciar_logger(archivo_log, nombre_modulo, log_level);
	free(archivo_log);
	free(nombre_modulo);

	pthread_mutex_init(&mutex_cpu, NULL);

	conexiones_memory_sticks = list_create();
	pthread_mutex_init(&mutex_conexiones_ms, NULL);

	tabla_segmentos_actual = list_create();
	pthread_mutex_init(&mutex_tabla_segmentos, NULL);

	
	int conexion_kernel_memory = conectar_con_modulo("IP_KERNEL_MEMORY", "PUERTO_KERNEL_MEMORY", config);
	int conexion_kernel_scheduler = conectar_con_modulo("IP_KERNEL_SCHEDULER", "PUERTO_KERNEL_SCHEDULER", config);
	int conexion_interrupciones = conectar_con_modulo("IP_KERNEL_SCHEDULER", "PUERTO_INTERRUPCIONES", config);
	log_debug(logger, "CPU %d conectada y esperando", id);

	handshake(id, conexion_kernel_memory);
	handshake(id, conexion_kernel_scheduler);
	handshake(id, conexion_interrupciones);

	pthread_t hilo_interrupciones;
	pthread_create(&hilo_interrupciones, NULL, escuchar_interrupciones, &conexion_interrupciones);
	pthread_detach(hilo_interrupciones);

	ciclo_principal(conexion_kernel_scheduler, conexion_kernel_memory, id);

	pthread_mutex_destroy(&mutex_cpu);
	pthread_mutex_destroy(&mutex_tabla_segmentos);
	pthread_mutex_destroy(&mutex_conexiones_ms);
	list_destroy_and_destroy_elements(tabla_segmentos_actual, free);
	list_destroy_and_destroy_elements(conexiones_memory_sticks, free);
	//liberar_conexion(conexion_kernel_memory);
	//liberar_conexion(conexion_kernel_scheduler);
	//liberar_conexion(conexion_memory_stick);
	log_destroy(logger);
	config_destroy(config);

	return 0;
}

void handshake(int id, int conexion)
{
	t_paquete *paquete = crear_paquete(HANDSHAKE_CPU);
	agregar_a_paquete(paquete, &id, sizeof(int));
	enviar_paquete(paquete, conexion);
	eliminar_paquete(paquete);
}

void informar_disponibilidad_cpu(int conexion_kernel_scheduler, int id)
{
	t_paquete *paquete = crear_paquete(CPU_DISPONIBLE);
	agregar_a_paquete(paquete, &id, sizeof(int));
	enviar_paquete(paquete, conexion_kernel_scheduler);
	eliminar_paquete(paquete);

	log_debug(logger, "CPU %d esperando a recibir órdenes para ejecutar procesos...", id);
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

void recibir_contexto_ejecucion(int conexion, t_registros *registros)
{
	t_list *contexto = recibir_paquete(conexion);

	t_registros *registros_recibidos = list_get(contexto, 0);
	*registros = *registros_recibidos;

	/*pthread_mutex_lock(&mutex_tabla_segmentos);
	list_clean_and_destroy_elements(tabla_segmentos_actual, free);

	int *cantidad_segmentos = list_get(contexto, 1);
	int indice_lista = 2;

	for(int i = 0; i < *cantidad_segmentos; i++) {
        t_segmento *segmento = malloc(sizeof(t_segmento));
		segmento->id_segmento = *(int *)list_get(contexto, indice_lista++);
		segmento->base_logica = *(uint32_t *)list_get(contexto, indice_lista++);
		segmento->tamanio = *(uint32_t *)list_get(contexto, indice_lista++);
		segmento->ip_memory_sticks = strdup((char *)list_get(contexto, indice_lista++));
		segmento->puerto_memory_sticks = strdup((char *)list_get(contexto, indice_lista++));
		segmento->base_fisica = *(uint32_t *)list_get(contexto, indice_lista++);
		list_add(tabla_segmentos_actual, segmento);
    }
	pthread_mutex_unlock(&mutex_tabla_segmentos);*/

	list_destroy_and_destroy_elements(contexto, free);
}

void solicitar_contexto_ejecucion(int pid, int conexion)
{
	t_paquete *paquete = crear_paquete(SOLICITUD_CONTEXTO_EJECUCION);
	agregar_a_paquete(paquete, &pid, sizeof(int));
	enviar_paquete(paquete, conexion);
	eliminar_paquete(paquete);

	log_debug(logger, "Solicitud del contexto de ejecución del PID %d realizada", pid);

	int cod_op = recibir_operacion(conexion);
	if (cod_op == RESPUESTA_CONTEXTO_EJECUCION)
	{
		recibir_contexto_ejecucion(conexion, &registros);
		log_debug(logger, "Contexto de ejecución del PID %d recibido", pid);
	}
}

char *etapa_fetch_instruccion(int pid, uint32_t pc, int conexion)
{
	log_info(logger, "## PID: %d - FETCH - Program Counter: %u", pid, pc);
	t_paquete *paquete = crear_paquete(SOLICITUD_INSTRUCCION);
	agregar_a_paquete(paquete, &pid, sizeof(int));
	agregar_a_paquete(paquete, &pc, sizeof(uint32_t));
	enviar_paquete(paquete, conexion);
	eliminar_paquete(paquete);

	log_debug(logger, "Solicitud de instrucción a ejecutar del proceso (PID %d, PC %u) realizada", pid, pc);

	int cod_op = recibir_operacion(conexion);
	if (cod_op == RESPUESTA_INSTRUCCION)
	{
		t_list *paquete_recibido = recibir_paquete(conexion);
		// asumiendo que el kernel memory manda un string con la instruccion
		char *instruccion = (char *)list_get(paquete_recibido, 0);

		list_destroy(paquete_recibido);
		log_debug(logger, "PID %d - FETCH - Instrucción recibida: [%s]", pid, instruccion);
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

	log_error(logger, "Instrucción no reconocida: [%s]", operacion);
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

/*int obtener_socket_memory_stick(char *ip, char *puerto, t_config *config, int id)
{
	pthread_mutex_lock(&mutex_conexiones_ms);
	for (int i = 0; i < list_size(conexiones_memory_sticks); i++)
	{
		t_conexion_ms *conexion = list_get(conexiones_memory_sticks, i);
		if (strcmp(conexion->ip, ip) == 0 && strcmp(conexion->puerto, puerto) == 0)
		{
			pthread_mutex_unlock(&mutex_conexiones_ms);
			return conexion->socket;
		}
	}
	pthread_mutex_unlock(&mutex_conexiones_ms);
	
	int nuevo_socket = conectar_con_modulo(ip, puerto, config);
	handshake(id, nuevo_socket);

	t_conexion_ms *nueva_conexion = malloc(sizeof(t_conexion_ms));
	nueva_conexion->ip = strdup(ip);
	nueva_conexion->puerto = strdup(puerto);
	nueva_conexion->socket = nuevo_socket;

	pthread_mutex_lock(&mutex_conexiones_ms);
	list_add(conexiones_memory_sticks, nueva_conexion);
	pthread_mutex_unlock(&mutex_conexiones_ms);

	return nuevo_socket;

}*/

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

/*t_segmento *buscar_segmento_por_direccion(uint32_t direccion_logica) {
    pthread_mutex_lock(&mutex_tabla_segmentos);
    for(int i = 0; i < list_size(tabla_segmentos_actual); i++) {
        t_segmento *segmento = list_get(tabla_segmentos_actual, i);
        if(direccion_logica >= segmento->base_logica && direccion_logica < (segmento->base_logica + segmento->tamanio)) {
            pthread_mutex_unlock(&mutex_tabla_segmentos);
            return segmento;
        }
    }
    pthread_mutex_unlock(&mutex_tabla_segmentos);
    return NULL;
}*/

void ejecutar_instruccion_set(char *registro, char *valor)
{
	uint32_t numero = (uint32_t)atoi(valor);
	escribir_registro(registro, numero);
	log_debug(logger, "Instrucción ejecutada correctamente");
}

void ejecutar_instruccion_sum(char *registro_destino, char *registro_origen)
{
	uint32_t valor_destino = leer_registro(registro_destino);
	uint32_t valor_origen = leer_registro(registro_origen);

	escribir_registro(registro_destino, valor_destino + valor_origen);
	log_debug(logger, "Instrucción ejecutada correctamente");
}

void ejecutar_instruccion_sub(char *registro_destino, char *registro_origen)
{
	uint32_t valor_destino = leer_registro(registro_destino);
	uint32_t valor_origen = leer_registro(registro_origen);

	escribir_registro(registro_destino, valor_destino - valor_origen);
	log_debug(logger, "Instrucción ejecutada correctamente");
}

bool ejecutar_instruccion_jnz(char *registro, char *instruccion)
{
	if (leer_registro(registro) != 0)
	{
		registros.pc = (uint32_t)atoi(instruccion);
		log_debug(logger, "Instrucción ejecutada correctamente");
		return true;
	}
	return false;
}

/*bool ejecutar_instruccion_mov_in(char *registro) 
{
	uint32_t direccion_logica = leer_registro(registro);
	t_segmento *segmento = buscar_segmento_por_direccion(direccion_logica);
	if (segmento == NULL) {
		log_error(logger, "Dirección lógica %u no pertenece a ningún segmento.", direccion_logica);
		return false;
	}
	int socket_memory_stick = obtener_socket_memory_stick(segmento->ip_memory_sticks, segmento->puerto_memory_sticks, config, id);
	
	t_paquete *paquete = crear_paquete(SOLICITUD_LECTURA);
	uint32_t desplazamiento = direccion_logica - segmento->base_logica;
	agregar_a_paquete(paquete, &desplazamiento, sizeof(uint32_t));
	agregar_a_paquete(paquete, &registros.ax, sizeof(uint32_t)); // suponemos que el tamaño a leer está en AX
	enviar_paquete(paquete, socket_memory_stick);
	eliminar_paquete(paquete);

	int cod_op = recibir_operacion(socket_memory_stick);
	if (cod_op == RESPUESTA_LECTURA)
	{
		t_list *respuesta = recibir_paquete(socket_memory_stick);
		void *contenido_leido = list_get(respuesta, 0);
		escribir_registro(registro, *(uint32_t *)contenido_leido); // suponemos que el contenido leído es un uint32_t
		list_destroy_and_destroy_elements(respuesta, free);
		log_debug(logger, "Instrucción MOV_IN ejecutada correctamente");
		return true;
	} else {
		log_error(logger, "Error al recibir la respuesta de lectura del Memory Stick.");
		return false;
	}
}*/

void enviar_contexto_ejecucion(int pid, int conexion_kernel_memory)
{
	t_paquete *paquete = crear_paquete(ACTUALIZAR_CONTEXTO_EJECUCION);
	agregar_a_paquete(paquete, &pid, sizeof(int));
	agregar_a_paquete(paquete, &registros, sizeof(t_registros));
	enviar_paquete(paquete, conexion_kernel_memory);
	eliminar_paquete(paquete);

	log_debug(logger, "Se envío el contexto de ejecución del PID %d al Kernel Memory", pid);
}

void enviar_syscall(int pid, int conexion_kernel_scheduler, cod_instruccion syscall, char **instruccion_parseada)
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
		uint32_t direccion_logica = leer_registro(instruccion_parseada[1]);
		uint32_t tamanio_io = leer_registro(instruccion_parseada[2]);
		agregar_a_paquete(paquete, &direccion_logica, sizeof(uint32_t));
		agregar_a_paquete(paquete, &tamanio_io, sizeof(uint32_t));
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

void loggear_estado_registros(int pid) {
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

bool etapa_execute_instruccion(char **instruccion_parseada, cod_instruccion instruccion_code, int pid, bool *pc_modificado, int conexion_kernel_memory, int conexion_kernel_scheduler)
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
		// seguir_ejecutando = ejecutar_instruccion_mov_in(instruccion_parseada[1]);
		break;
	case MOV_OUT:
		log_info(logger, "## PID: %d  - Ejecutando: %s - %s", pid, nombre_instruccion, instruccion_parseada[1]);
		// seguir_ejecutando = ejecutar_instruccion_mov_out(instruccion_parseada[1]);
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
		// seguir_ejecutando = ejecutar_instruccion_copy_mov(instruccion_parseada[1]);
		break;

	// Syscalls
	case MUTEX_CREATE:
	case MUTEX_LOCK:
	case MUTEX_UNLOCK:
	case MEM_ALLOC:
	case MEM_FREE:
	case SLEEP:
	case STDOUT:
	case STDIN:
	case INIT_PROC:
	case EXIT:
		log_info(logger, "## PID: %d  - Ejecutando: %s", pid, nombre_instruccion);
		if (!(*pc_modificado))
		{
			registros.pc++;
			*pc_modificado = true;
		}
		enviar_contexto_ejecucion(pid, conexion_kernel_memory);
		enviar_syscall(pid, conexion_kernel_scheduler, instruccion_code, instruccion_parseada);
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
		motivo_desalojo = motivo_actual_interrupcion;
		interrupcion_pendiente = false;
	}
	pthread_mutex_unlock(&mutex_cpu);
	return motivo_desalojo;
}

void devolver_pid(int pid, int conexion_kernel_scheduler, op_code motivo)
{
	t_paquete *paquete = crear_paquete(motivo);
	agregar_a_paquete(paquete, &pid, sizeof(int));
	enviar_paquete(paquete, conexion_kernel_scheduler);
	eliminar_paquete(paquete);

	log_debug(logger, "Se devolvió el PID %d al Kernel Scheduler por el motivo %d", pid, motivo);
}

void ejecutar_ciclo_instruccion(int pid, int conexion_kernel_memory, int conexion_kernel_scheduler)
{
	bool proceso_ejecutando = true;
	while (proceso_ejecutando)
	{
		// 1 - Etapa FETCH
		char *instruccion = etapa_fetch_instruccion(pid, registros.pc, conexion_kernel_memory);
		if (instruccion == NULL)
		{
			break;
		}

		// 2 - Etapa DECODE
		cod_instruccion instruccion_code;
		char **instruccion_parseada = etapa_decode_instruccion(instruccion, &instruccion_code);

		// bool traduccion_direccion = requiere_traduccion_direccion(operacion);
		// se verifica si la instruccion requiere de una traduccion de direccion logica a direccion fisica
		// plantear como se implementaria la traduccion en el caso que sea necesario

		// 3 - Etapa EXECUTE
		// debido a que se debe actualizar el pc sumandole 1 siempre y cuando el pc no haya sido modificado por la instruccion a ejecutar, declaro un flag pc_modificado
		bool pc_modificado = false;
		proceso_ejecutando = etapa_execute_instruccion(instruccion_parseada, instruccion_code, pid, &pc_modificado, conexion_kernel_memory, conexion_kernel_scheduler);

		if (proceso_ejecutando) {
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
			log_debug(logger, "Interrumpiendo ejecución de PID %d", pid);
			enviar_contexto_ejecucion(pid, conexion_kernel_memory);
			devolver_pid(pid, conexion_kernel_scheduler, motivo_desalojo);
			proceso_ejecutando = false;
		}

		string_array_destroy(instruccion_parseada);
		free(instruccion);
	}
}

void ciclo_principal(int conexion_kernel_scheduler, int conexion_kernel_memory, int id)
{
	informar_disponibilidad_cpu(conexion_kernel_scheduler, id);

	while (1)
	{
		int cod_op = recibir_operacion(conexion_kernel_scheduler);

		pthread_mutex_lock(&mutex_cpu);
		if (!cpu_activa)
		{
			pthread_mutex_unlock(&mutex_cpu);
			log_warning(logger, "CPU %d desactivada", id);
			break;
		}
		pthread_mutex_unlock(&mutex_cpu);

		if (cod_op == EJECUTAR_PROCESO) {
			t_list *paquete_pid = recibir_paquete(conexion_kernel_scheduler);
			int pid = *(int *)list_get(paquete_pid, 0);
			list_destroy_and_destroy_elements(paquete_pid, free);

			log_debug(logger, "Orden recibida: Ejecutar PID %d", pid);

			pthread_mutex_lock(&mutex_cpu);
			pid_en_ejecucion = pid;
			interrupcion_pendiente = false;
			pthread_mutex_unlock(&mutex_cpu);
			// se solicita al Kernel Memory el contexto de ejecucion del proceso a ejecutar en base al PID recibido
			solicitar_contexto_ejecucion(pid, conexion_kernel_memory);
			// se realiza la ejecucion del ciclo de instruccion al obtener el contexto de ejecucion
			ejecutar_ciclo_instruccion(pid, conexion_kernel_memory, conexion_kernel_scheduler);

			pthread_mutex_lock(&mutex_cpu);
			pid_en_ejecucion = -1;
			pthread_mutex_unlock(&mutex_cpu);

			informar_disponibilidad_cpu(conexion_kernel_scheduler, id);
		} else {
			log_warning(logger, "Se recibió un código de operación distinto a EJECUTAR_PROCESO");
		}
	}
}