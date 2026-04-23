#include "../../utils/src/utils/hello.h"

t_list *lista_sockets;

void *atender_cpu(void* arg);
void esperar_conexiones(int server_fd);
void handshake(int tamanio, int conexion) ;