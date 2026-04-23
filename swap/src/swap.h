#include "../../utils/src/utils/hello.h"

char *swap_path;
int tamanio_bloque;
int tamanio_total;

void handshake(int tamanio_bloque, int tamanio_total, int conexion);
void escribir_bloque(int conexion);
void leer_bloque(int conexion);
void recibirOperaciones(int conexion);