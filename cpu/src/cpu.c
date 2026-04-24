// CPU - fragui

#include "cpu.h"

sem_t sem_ejecutar;
pthread_mutex_t mutex_cpu;
int pid_a_ejecutar = -1;
int pid_en_ejecucion = -1;
bool interrupcion_pendiente = false;

int main(int argc, char* argv[]) {

	error_argumentos(argc, 2);

	t_config* config;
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

	sem_init(&sem_ejecutar, 0, 0);
	pthread_mutex_init(&mutex_cpu, NULL);

	int conexion_kernel_memory = conectar_con_modulo("IP_KERNEL_MEMORY", "PUERTO_KERNEL_MEMORY", config);
	int conexion_kernel_scheduler = conectar_con_modulo("IP_KERNEL_SCHEDULER", "PUERTO_KERNEL_SCHEDULER", config);
	int conexion_memory_stick = conectar_con_modulo("IP_MEMORY_STICK", "PUERTO_MEMORY_STICK", config);
	log_debug(logger, "CPU %d conectada y esperando", id);

	handshake(id, conexion_kernel_memory);
	handshake(id, conexion_kernel_scheduler);
	handshake(id, conexion_memory_stick);
	
	log_debug(logger, "Esperando a recibir ordenes para ejecutar procesos...");

	pthread_t hilo_scheduler;
	pthread_create(&hilo_scheduler, NULL, escuchar_kernel_scheduler, &conexion_kernel_scheduler);
	pthread_detach(hilo_scheduler);

	recibir_operaciones_ks(conexion_kernel_scheduler, conexion_kernel_memory);

	liberar_conexion(conexion_kernel_memory);
    liberar_conexion(conexion_kernel_scheduler);
    liberar_conexion(conexion_memory_stick);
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

void* escuchar_kernel_scheduler(void* arg) {
	int conexion = *(int*)arg;

	while(1) {
		int cod_op = recibir_operacion(conexion);
		int pid_recibido;
		t_list* paquete_pid;
		
		switch(cod_op) {
			case EJECUTAR_PROCESO: 
				// se recibe el PID del proceso que el Kernel Scheduler pretende ejecutar con su planificacion
                paquete_pid = recibir_paquete(conexion);
                pid_recibido = *(int*)list_get(paquete_pid, 0);
                list_destroy_and_destroy_elements(paquete_pid, free);

				log_debug(logger, "Order recibida: Ejecutar PID %d", pid_recibido);

				pthread_mutex_lock(&mutex_cpu);
				pid_a_ejecutar = pid_recibido;
				pthread_mutex_unlock(&mutex_cpu);

				sem_post(&sem_ejecutar);
				break;
			case INTERRUPCION:
				paquete_pid = recibir_paquete(conexion);
				pid_recibido = *(int*)list_get(paquete_pid, 0);
				list_destroy_and_destroy_elements(paquete_pid, free);

				pthread_mutex_lock(&mutex_cpu);
				if (pid_en_ejecucion == pid_recibido) {
					interrupcion_pendiente = true;
				}
				pthread_mutex_unlock(&mutex_cpu);
				break;
			case -1:
				log_error(logger, "Se perdió la conexión con el Kernel Scheduler.");
				return NULL;
                break;
            default:
                log_warning(logger, "Operación desconocida del Kernel Scheduler.");
                break;
        }		
	}
	return NULL;
}

void recibir_operaciones_ks(int conexion_kernel_scheduler, int conexion_kernel_memory) {
	while(1) {
		sem_wait(&sem_ejecutar);

		pthread_mutex_lock(&mutex_cpu);
		int pid = pid_a_ejecutar;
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
	
	}
}

void recibir_contexto_ejecucion(int conexion) 
{
	t_list* contexto = recibir_paquete(conexion);
	
	void* stream_registros = list_get(contexto, 0);
	memcpy(&registros, stream_registros, sizeof(t_registros));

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
	if (cod_op == RESPUESTA_CONTEXTO_EJECUCION) {
		recibir_contexto_ejecucion(conexion);
	}
}

char* etapa_fetch_instruccion(int pid, uint32_t pc, int conexion) 
{
	log_info(logger, "## PID: %d - FETCH - Program Counter: %u", pid, pc);
	t_paquete* paquete = crear_paquete(SOLICITUD_INSTRUCCION);
	agregar_a_paquete(paquete, &pid, sizeof(int));
	agregar_a_paquete(paquete, &pc, sizeof(uint32_t));
	enviar_paquete(paquete, conexion);
	eliminar_paquete(paquete);

	log_debug(logger, "Solicitud de instruccion a ejecutar del proceso (PID %d, PC %u) realizada", pid, pc);

	int cod_op = recibir_operacion(conexion);
	if (cod_op == RESPUESTA_INSTRUCCION) {
		t_list* paquete_recibido = recibir_paquete(conexion);
		// asumiendo que el kernel memory manda un string con la instruccion
		char* instruccion = (char*)list_get(paquete_recibido, 0);

		list_destroy(paquete_recibido);
		log_debug(logger, "PID %d - FETCH - Instruccion recibida: [%s]", pid, instruccion);
		return instruccion;
	} else {
		log_error(logger, "PID %d - FETCH - No se recibio la instruccion correctamente", pid);
		return NULL;
	}
}

cod_instruccion obtener_instruccion(char* operacion) 
{
    if (strcmp(operacion, "NOOP") == 0) return NOOP;
    if (strcmp(operacion, "SET") == 0) return SET;
    if (strcmp(operacion, "MOV_IN") == 0) return MOV_IN;
    if (strcmp(operacion, "MOV_OUT") == 0) return MOV_OUT;
    if (strcmp(operacion, "SUM") == 0) return SUM;
    if (strcmp(operacion, "SUB") == 0) return SUB;
    if (strcmp(operacion, "JNZ") == 0) return JNZ;
    if (strcmp(operacion, "COPY_MEM") == 0) return COPY_MEM;
    if (strcmp(operacion, "MUTEX_CREATE") == 0) return MUTEX_CREATE;
    if (strcmp(operacion, "MUTEX_LOCK") == 0) return MUTEX_LOCK;
    if (strcmp(operacion, "MUTEX_UNLOCK") == 0) return MUTEX_UNLOCK;
    if (strcmp(operacion, "MEM_ALLOC") == 0) return MEM_ALLOC;
    if (strcmp(operacion, "MEM_FREE") == 0) return MEM_FREE;
    if (strcmp(operacion, "SLEEP") == 0) return SLEEP;
    if (strcmp(operacion, "STDOUT") == 0) return STDOUT;
    if (strcmp(operacion, "STDIN") == 0) return STDIN;
    if (strcmp(operacion, "INIT_PROC") == 0) return INIT_PROC;
    if (strcmp(operacion, "EXIT") == 0) return EXIT;

	log_error(logger, "Instruccion no reconocida: [%s]", operacion);
    return ERROR; 
}

char** etapa_decode_instruccion(char* instruccion, cod_instruccion* instruccion_code) {
	char** instruccion_parseada = string_split(instruccion, " ");
	// al parsear la instruccion, se separa la orden de los argumentos de la instruccion
	// se usa char** debido a que cada argumento que se mete en el array de string_split es un char*
	char* operacion = instruccion_parseada[0];
	// el primer elemento de la instruccion parseada va a ser la operacion a ejecutar
	*instruccion_code = obtener_instruccion(operacion);
	return instruccion_parseada;
}

bool etapa_execute_instruccion(char** instruccion_parseada, cod_instruccion instruccion_code, int pid, bool* pc_modificado, int conexion_kernel_memory, int conexion_kernel_scheduler) {
	bool seguir_ejecutando = true;
	char* nombre_instruccion = instruccion_parseada[0];

	switch(instruccion_code) {
			case NOOP:
				log_info(logger, "## PID: %d  - Ejecutando: %s", pid, nombre_instruccion);
				break;
			case SET:
				log_info(logger, "## PID: %d  - Ejecutando: %s - %s %s", pid, nombre_instruccion, instruccion_parseada[1], instruccion_parseada[2]);
				// ejecutar_instruccion_set(instruccion_parseada[1], instruccion_parseada[2]);
				break;
			case MOV_IN:
				log_info(logger, "## PID: %d  - Ejecutando: %s - %s", pid, nombre_instruccion, instruccion_parseada[1]);
				// implementar como ejecutar la instruccion mov_in
				break;
			case MOV_OUT:
				log_info(logger, "## PID: %d  - Ejecutando: %s - %s", pid, nombre_instruccion, instruccion_parseada[1]);
				// implementar como ejecutar la instruccion mov_out
				break;
			case SUM:
				log_info(logger, "## PID: %d  - Ejecutando: %s - %s %s", pid, nombre_instruccion, instruccion_parseada[1], instruccion_parseada[2]);
				// ejecutar_instruccion_sum(instruccion_parseada[1], instruccion_parseada[2]);
				break;
			case SUB:
				log_info(logger, "## PID: %d  - Ejecutando: %s - %s %s", pid, nombre_instruccion, instruccion_parseada[1], instruccion_parseada[2]);
				// ejecutar_instruccion_sub(instruccion_parseada[1], instruccion_parseada[2]);
				break;
			case JNZ:
				log_info(logger, "## PID: %d  - Ejecutando: %s - %s %s", pid, nombre_instruccion, instruccion_parseada[1], instruccion_parseada[2]);
				// implementar como ejecutar la instruccion jnz
				break;
			case COPY_MEM:
				log_info(logger, "## PID: %d  - Ejecutando: %s - %s", pid, nombre_instruccion, instruccion_parseada[1]);
				// implementar como ejecutar la instruccion copy_mem
				break;
			
			// SYScalls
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

bool etapa_check_interruption(int pid) {
	bool hay_interrupcion = false;

	pthread_mutex_lock(&mutex_cpu);
	if(interrupcion_pendiente && pid_en_ejecucion == pid) {
		hay_interrupcion = true;
		interrupcion_pendiente = false;
	}
	pthread_mutex_unlock(&mutex_cpu);
	return hay_interrupcion;
}

void enviar_contexto_ejecucion(int pid, int conexion_kernel_memory) {
	t_paquete* paquete = crear_paquete(ACTUALIZAR_CONTEXTO_EJECUCION);
	agregar_a_paquete(paquete, &pid, sizeof(int));
	agregar_a_paquete(paquete, &registros, sizeof(t_registros));
	enviar_paquete(paquete, conexion_kernel_memory);
	eliminar_paquete(paquete);

	log_debug(logger, "Se envío el contexto de ejecución del PID %d al Kernel Memory", pid);

}

void devolver_pid(int pid, int conexion_kernel_scheduler, op_code motivo) {
	t_paquete* paquete = crear_paquete(motivo);
	agregar_a_paquete(paquete, &pid, sizeof(int));
	enviar_paquete(paquete, conexion_kernel_scheduler);
	eliminar_paquete(paquete);

	log_debug(logger, "Se devolvió el PID %d al Kernel Scheduler por el motivo %d", pid, motivo);
}

void ejecutar_ciclo_instruccion(int pid, int conexion_kernel_memory, int conexion_kernel_scheduler) {
	// se comienza el ciclo de instruccion 
	bool proceso_ejecutando = true;
	while(proceso_ejecutando) {
		// 1 - Etapa FETCH
		char* instruccion = etapa_fetch_instruccion(pid, registros.pc, conexion_kernel_memory);
		if(instruccion == NULL) {
			break;
		}
			
		// 2 - Etapa DECODE
		cod_instruccion instruccion_code;
		char** instruccion_parseada = etapa_decode_instruccion(instruccion, &instruccion_code);

		// bool traduccion_direccion = requiere_traduccion_direccion(operacion);
		// se verifica si la instruccion requiere de una traduccion de direccion logica a direccion fisica
		// plantear como se implementaria la traduccion en el caso que sea necesario
		
		// 3 - Etapa EXECUTE
		// debido a que se debe actualizar el pc sumandole 1 siempre y cuando el pc no haya sido modificado por la instruccion a ejecutar, declaro un flag pc_modificado
		bool pc_modificado = false;
		proceso_ejecutando = etapa_execute_instruccion(instruccion_parseada, instruccion_code, pid, &pc_modificado, conexion_kernel_memory, conexion_kernel_scheduler);
		
		if (proceso_ejecutando && !pc_modificado) {
			registros.pc++;
		}

		// 4 - Etapa CHECK INTERRUPTION
		if(proceso_ejecutando && etapa_check_interruption(pid)) {
			log_info(logger, "## Interrupción recibida");
			log_debug(logger, "Interrumpiendo ejecución de PID %d", pid);
			enviar_contexto_ejecucion(pid, conexion_kernel_memory);
			devolver_pid(pid, conexion_kernel_scheduler, INTERRUPCION);
			proceso_ejecutando = false;

		}

		string_array_destroy(instruccion_parseada);
		free(instruccion);
		
	}
}