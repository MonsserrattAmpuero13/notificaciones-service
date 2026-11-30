package cl.duoc.pedidos360.notificaciones_service.service;

import cl.duoc.pedidos360.notificaciones_service.dto.AlertaStockEvent;
import cl.duoc.pedidos360.notificaciones_service.dto.PedidoEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Service;

import java.text.NumberFormat;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class NotificacionService {

    private static final Logger log = LoggerFactory.getLogger(NotificacionService.class);

    private final JavaMailSender mailSender;   // null si no hay configuracion de correo
    private final boolean emailActivo;         // app.email.enabled (apagado por defecto)
    private final String remitente;            // app.email.from

    /**
     * Un mismo evento llega por Service Bus y por Kafka: se recuerda el tracking ya avisado
     * para enviar un solo correo por pedido.
     */
    private final Set<String> correosEnviados = ConcurrentHashMap.newKeySet();

    @Autowired
    public NotificacionService(ObjectProvider<JavaMailSender> mailSender,
                               @Value("${app.email.enabled:false}") boolean emailActivo,
                               @Value("${app.email.from:}") String remitente) {
        this(mailSender.getIfAvailable(), emailActivo, remitente);
    }

    NotificacionService(JavaMailSender mailSender, boolean emailActivo, String remitente) {
        this.mailSender = mailSender;
        this.emailActivo = emailActivo;
        this.remitente = remitente;
    }

    /** Sin correo configurado (pruebas y modo simulado). */
    public NotificacionService() {
        this((JavaMailSender) null, false, "");
    }

    public void enviar(PedidoEvent evento) {
        if (evento.tracking() == null || evento.tracking().isBlank()) {
            throw new IllegalArgumentException("Evento sin tracking");
        }
        // Casos de prueba para la demo
        if ("ERROR".equalsIgnoreCase(evento.cliente())) {
            throw new IllegalArgumentException("Cliente de prueba: error no recuperable");
        }
        if ("FALLA".equalsIgnoreCase(evento.cliente())) {
            throw new IllegalStateException("Cliente de prueba: falla temporal");
        }
        log.info("Notificacion enviada: pedido {} de {} con destino {}",
                evento.tracking(), evento.cliente(), evento.destino());
        enviarCorreo(evento);
    }

    /**
     * Correo al cliente. Es un canal secundario: si el envio falla se registra el error pero el evento
     * se considera procesado (no se reintenta ni va a la DLQ por un problema de SMTP).
     */
    private void enviarCorreo(PedidoEvent evento) {
        if (!emailActivo || mailSender == null) {
            return;
        }
        String destino = evento.email();
        if (destino == null || destino.isBlank()) {
            log.info("Pedido {} sin correo de cliente: no se envia email", evento.tracking());
            return;
        }
        if (!correosEnviados.add(evento.tracking())) {
            log.debug("Correo del pedido {} ya enviado por el otro canal", evento.tracking());
            return;
        }
        try {
            SimpleMailMessage mensaje = new SimpleMailMessage();
            mensaje.setFrom(remitente);
            mensaje.setTo(destino.trim());
            mensaje.setSubject("Pedidos360 - Tu pedido " + evento.tracking() + " fue creado");
            mensaje.setText(cuerpo(evento));
            mailSender.send(mensaje);
            log.info("Email enviado a {} por el pedido {}", enmascarar(destino), evento.tracking());
        } catch (Exception e) {
            correosEnviados.remove(evento.tracking());
            log.error("No se pudo enviar el email del pedido {}: {}", evento.tracking(), e.getMessage());
        }
    }

    private String cuerpo(PedidoEvent evento) {
        String total = NumberFormat.getCurrencyInstance(Locale.forLanguageTag("es-CL")).format(evento.total());
        return "Hola " + evento.cliente() + ",\n\n"
                + "Tu pedido fue creado correctamente.\n\n"
                + "Numero de seguimiento: " + evento.tracking() + "\n"
                + "Destino: " + evento.destino() + "\n"
                + "Total: " + total + "\n\n"
                + "Gracias por preferirnos.\n"
                + "Equipo Pedidos360\n";
    }

    /** Evita dejar el correo completo en los logs (ej: mo***@gmail.com). */
    private String enmascarar(String correo) {
        int arroba = correo.indexOf('@');
        if (arroba <= 2) {
            return "***" + correo.substring(Math.max(arroba, 0));
        }
        return correo.substring(0, 2) + "***" + correo.substring(arroba);
    }

    public void alertarStock(AlertaStockEvent evento) {
        if (evento.sku() == null || evento.sku().isBlank()) {
            throw new IllegalArgumentException("Alerta sin SKU");
        }
        log.warn("ALERTA DE STOCK: {} ({}) tiene {} unidades; el minimo es {}",
                evento.nombre(), evento.sku(), evento.stockActual(), evento.stockMinimo());
    }
}
