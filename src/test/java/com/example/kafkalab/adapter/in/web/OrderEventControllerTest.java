package com.example.kafkalab.adapter.in.web;

import com.example.kafkalab.application.port.in.PublishOrderEventCommand;
import com.example.kafkalab.application.port.in.PublishOrderEventUseCase;
import com.example.kafkalab.application.port.out.OrderEventPublishFailedException;
import com.example.kafkalab.application.port.out.PublishReceipt;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.net.URI;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.then;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Web adapter'ının HTTP sözleşmesini doğrular.
 *
 * <p>Use case sahte bir bean'dir; bu testte Kafka da domain de yoktur.
 * Adapter'ın tek işi HTTP ile use case arasında çeviri yapmaktır.
 */
@WebMvcTest(OrderEventController.class)
class OrderEventControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private PublishOrderEventUseCase publishOrderEvent;

    @Test
    void basariliYayinTopicPartitionVeOffsetDoner() throws Exception {

        UUID eventId = UUID.randomUUID();

        given(publishOrderEvent.publish(any()))
                .willReturn(CompletableFuture.completedFuture(
                        new PublishReceipt(eventId, "order-events", 2, 7L)));

        MvcResult started = mockMvc
                .perform(post("/orders/order-1/events").param("type", "CREATED"))
                .andExpect(request().asyncStarted())
                .andReturn();

        mockMvc.perform(asyncDispatch(started))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.code").value("EVENT_PUBLISHED"))
                .andExpect(jsonPath("$.eventId").value(eventId.toString()))
                .andExpect(jsonPath("$.topic").value("order-events"))
                .andExpect(jsonPath("$.partition").value(2))
                .andExpect(jsonPath("$.offset").value(7));
    }

    @Test
    void gonderimHatasi503VeKaybolanEventIdDoner() throws Exception {

        UUID eventId = UUID.randomUUID();

        given(publishOrderEvent.publish(any()))
                .willReturn(CompletableFuture.failedFuture(
                        new OrderEventPublishFailedException(
                                eventId,
                                new IllegalStateException("broker kapalı"))));

        MvcResult started = mockMvc
                .perform(post("/orders/order-1/events").param("type", "CREATED"))
                .andExpect(request().asyncStarted())
                .andReturn();

        mockMvc.perform(asyncDispatch(started))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.code").value("KAFKA_PUBLISH_FAILED"))
                .andExpect(jsonPath("$.eventId").value(eventId.toString()));
    }

    @Test
    void eventIdParametresiVerilirseAyniKimlikleYenidenYayinlanir()
            throws Exception {

        UUID eventId = UUID.randomUUID();

        given(publishOrderEvent.publish(any()))
                .willReturn(CompletableFuture.completedFuture(
                        new PublishReceipt(eventId, "order-events", 0, 1L)));

        MvcResult started = mockMvc
                .perform(post("/orders/order-1/events")
                        .param("type", "CREATED")
                        .param("eventId", eventId.toString()))
                .andExpect(request().asyncStarted())
                .andReturn();

        mockMvc.perform(asyncDispatch(started))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.eventId").value(eventId.toString()));

        ArgumentCaptor<PublishOrderEventCommand> captor =
                ArgumentCaptor.forClass(PublishOrderEventCommand.class);

        then(publishOrderEvent).should().publish(captor.capture());

        assertThat(captor.getValue().eventId()).isEqualTo(eventId);
        assertThat(captor.getValue().isNewEvent()).isFalse();
    }

    @Test
    void eventIdVerilmezseYeniKimlikUretilmesiIcinBosGecilir()
            throws Exception {

        given(publishOrderEvent.publish(any()))
                .willReturn(CompletableFuture.completedFuture(
                        new PublishReceipt(
                                UUID.randomUUID(), "order-events", 0, 1L)));

        MvcResult started = mockMvc
                .perform(post("/orders/order-1/events")
                        .param("type", "CREATED"))
                .andExpect(request().asyncStarted())
                .andReturn();

        mockMvc.perform(asyncDispatch(started)).andExpect(status().isOk());

        ArgumentCaptor<PublishOrderEventCommand> captor =
                ArgumentCaptor.forClass(PublishOrderEventCommand.class);

        then(publishOrderEvent).should().publish(captor.capture());

        assertThat(captor.getValue().isNewEvent()).isTrue();
    }

    @Test
    void bosOrderIdIcin400Doner() throws Exception {

        // URI nesnesi verilir: string şablonu ikinci kez kodlar ve boşluk
        // "%2520" hâline gelir.
        mockMvc.perform(post(URI.create("/orders/%20/events"))
                        .param("type", "CREATED"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.code").value("INVALID_ORDER_EVENT"));
    }
}
