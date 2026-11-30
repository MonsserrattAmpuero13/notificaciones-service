package cl.duoc.pedidos360.notificaciones_service.dto;

/**
 * Evento de pedido creado. El correo del cliente es opcional: si no viene, solo se registra la notificacion en el log.
 */
public record PedidoEvent(Long id, String tracking, String cliente, String destino, double total, String email) {

    /** Constructor sin correo (eventos antiguos o pedidos sin cotizacion de origen). */
    public PedidoEvent(Long id, String tracking, String cliente, String destino, double total) {
        this(id, tracking, cliente, destino, total, null);
    }
}
