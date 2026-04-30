#ifndef IO_H_
#define IO_H_

#include "../../utils/src/utils/hello.h"



void handshake(int conexion, t_tipo_io tipo);
t_tipo_io obtener_tipo_io(char *tipo_string);
void escuchar_kernel_scheduler(int conexion, t_tipo_io tipo);
void recibir_respuestas_io(int socket);
void registrar_nuevo_io(int socket, t_tipo_io tipo);

#endif 