package cl.duoc.pedidos360.notificaciones_service.service;

import cl.duoc.pedidos360.notificaciones_service.dto.PedidoEvent;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.mail.MailSendException;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

class NotificacionEmailTest {

    private final JavaMailSender correo = mock(JavaMailSender.class);

    private PedidoEvent evento(String email) {
        return new PedidoEvent(1L, "TRK-100", "Cliente Demo", "Santiago, RM", 25000, email);
    }

    @Test
    void enviaCorreoCuandoEstaActivoYHayDestinatario() {
        NotificacionService service = new NotificacionService(correo, true, "pedidos@ejemplo.cl");
        service.enviar(evento("cliente@ejemplo.cl"));

        ArgumentCaptor<SimpleMailMessage> captor = ArgumentCaptor.forClass(SimpleMailMessage.class);
        verify(correo).send(captor.capture());
        SimpleMailMessage enviado = captor.getValue();
        assertEquals("cliente@ejemplo.cl", enviado.getTo()[0]);
        assertEquals("pedidos@ejemplo.cl", enviado.getFrom());
        assertTrue(enviado.getSubject().contains("TRK-100"));
    }

    @Test
    void noEnviaNadaConElInterruptorApagado() {
        NotificacionService service = new NotificacionService(correo, false, "pedidos@ejemplo.cl");
        service.enviar(evento("cliente@ejemplo.cl"));
        verify(correo, never()).send(any(SimpleMailMessage.class));
    }

    @Test
    void noEnviaSiElEventoNoTraeCorreo() {
        NotificacionService service = new NotificacionService(correo, true, "pedidos@ejemplo.cl");
        service.enviar(evento(null));
        service.enviar(evento("  "));
        verify(correo, never()).send(any(SimpleMailMessage.class));
    }

    @Test
    void enviaUnSoloCorreoPorPedidoAunqueLleguePorDosCanales() {
        NotificacionService service = new NotificacionService(correo, true, "pedidos@ejemplo.cl");
        service.enviar(evento("cliente@ejemplo.cl")); // Service Bus
        service.enviar(evento("cliente@ejemplo.cl")); // Kafka
        verify(correo, times(1)).send(any(SimpleMailMessage.class));
    }

    @Test
    void unaFallaDeSmtpNoRompeElProcesamientoYPermiteReintentar() {
        NotificacionService service = new NotificacionService(correo, true, "pedidos@ejemplo.cl");
        doThrow(new MailSendException("SMTP caido")).when(correo).send(any(SimpleMailMessage.class));
        assertDoesNotThrow(() -> service.enviar(evento("cliente@ejemplo.cl")));
        assertDoesNotThrow(() -> service.enviar(evento("cliente@ejemplo.cl")));
        verify(correo, times(2)).send(any(SimpleMailMessage.class));
    }

    @Test
    void losClientesDePruebaNoGeneranCorreo() {
        NotificacionService service = new NotificacionService(correo, true, "pedidos@ejemplo.cl");
        PedidoEvent error = new PedidoEvent(2L, "TRK-2", "ERROR", "Santiago", 1000, "cliente@ejemplo.cl");
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class, () -> service.enviar(error));
        verify(correo, never()).send(any(SimpleMailMessage.class));
    }
}
