package com.kumar.service;

import com.kumar.PaymentEventsProducer;
import com.kumar.entity.PaymentTransaction;
import com.kumar.events.SeatReservedEvent;
import com.kumar.exception.PaymentServiceException;
import com.kumar.repository.PaymentTransactionRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Optional;


@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final PaymentEventsProducer eventsProducer;
    private final PaymentTransactionRepository paymentTransactionRepository;

    public PaymentService(PaymentEventsProducer eventsProducer,
                          PaymentTransactionRepository paymentTransactionRepository) {
        this.eventsProducer = eventsProducer;
        this.paymentTransactionRepository = paymentTransactionRepository;
    }


    public void processPayment(SeatReservedEvent event) {

        try {
            log.info("Processing payment for bookingId: {}", event.bookingId());

            Optional<PaymentTransaction> existing = paymentTransactionRepository.findByBookingId(event.bookingId());
            if (existing.isPresent()) {
                log.info("Payment already processed for bookingId: {} with status: {}",
                        event.bookingId(), existing.get().getStatus());
                return;
            }

            // Simulate payment failure scenario
            if (event.amount() > 2000) {
                log.info("Payment amount exceeds limit for bookingId: {}", event.bookingId());
                paymentTransactionRepository.save(PaymentTransaction.builder()
                        .bookingId(event.bookingId())
                        .amount(event.amount())
                        .status("FAILED")
                        .failureReason("Payment amount exceeds simulated limit of 2000")
                        .build());
                // failure events
                eventsProducer.publishPaymentFailureEvent(event);
            } else {
                paymentTransactionRepository.save(PaymentTransaction.builder()
                        .bookingId(event.bookingId())
                        .amount(event.amount())
                        .status("SUCCESS")
                        .build());
                // success event
                eventsProducer.publishPaymentSuccessEvent(event);
                log.info("✅ Payment successful for bookingId: {}", event.bookingId());
            }

        } catch (Exception e) {
            log.error("❌ Payment failed for bookingId: {}. Reason: {}", event.bookingId(), e.getMessage());
            throw new PaymentServiceException("Payment processing failed for bookingId: " + event.bookingId());
        }
    }

    public List<PaymentTransaction> getAllPayments() {
        return paymentTransactionRepository.findAll();
    }

    public Optional<PaymentTransaction> getPaymentByBookingId(String bookingId) {
        return paymentTransactionRepository.findByBookingId(bookingId);
    }

}
