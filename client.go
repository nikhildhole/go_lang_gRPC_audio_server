package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	pb "go_lang_gRPC_audio_client/voip_separate"

	"google.golang.org/grpc"
)

// -------------------------
// Audio config
// -------------------------
const (
	rate     = 16000
	channels = 1
	bits     = 16
	chunk    = 1024 // samples per chunk
)

// generateBeep generates a sine-wave beep for durationSec seconds
func generateBeep(durationSec float64) []int16 {
	samples := int(float64(rate) * durationSec)
	data := make([]int16, samples)
	freq := 440.0 // A4
	amp := 0.5    // amplitude fraction of max int16
	for i := 0; i < samples; i++ {
		t := float64(i) / float64(rate)
		sample := amp * math.Sin(2*math.Pi*freq*t)
		data[i] = int16(sample * 32767.0)
	}
	return data
}

// int16 -> little-endian []byte
func int16SliceToBytes(data []int16) []byte {
	buf := make([]byte, len(data)*2)
	for i, v := range data {
		// little endian
		buf[i*2] = byte(v)
		buf[i*2+1] = byte(v >> 8)
	}
	return buf
}

// write placeholder WAV header (dataLen=0 for now)
func writeWavHeaderPlaceholder(f *os.File) error {
	// RIFF header
	if _, err := f.Write([]byte("RIFF")); err != nil {
		return err
	}
	// Placeholder for ChunkSize (4 bytes)
	if err := binary.Write(f, binary.LittleEndian, uint32(0)); err != nil {
		return err
	}
	if _, err := f.Write([]byte("WAVE")); err != nil {
		return err
	}
	// fmt subchunk
	if _, err := f.Write([]byte("fmt ")); err != nil {
		return err
	}
	if err := binary.Write(f, binary.LittleEndian, uint32(16)); err != nil { // Subchunk1Size
		return err
	}
	if err := binary.Write(f, binary.LittleEndian, uint16(1)); err != nil { // PCM
		return err
	}
	if err := binary.Write(f, binary.LittleEndian, uint16(channels)); err != nil {
		return err
	}
	if err := binary.Write(f, binary.LittleEndian, uint32(rate)); err != nil {
		return err
	}
	byteRate := uint32(rate * channels * bits / 8)
	if err := binary.Write(f, binary.LittleEndian, byteRate); err != nil {
		return err
	}
	blockAlign := uint16(channels * bits / 8)
	if err := binary.Write(f, binary.LittleEndian, blockAlign); err != nil {
		return err
	}
	if err := binary.Write(f, binary.LittleEndian, uint16(bits)); err != nil {
		return err
	}
	// data subchunk header with placeholder size
	if _, err := f.Write([]byte("data")); err != nil {
		return err
	}
	if err := binary.Write(f, binary.LittleEndian, uint32(0)); err != nil {
		return err
	}
	return nil
}

// update WAV header with correct sizes (call after writing all PCM bytes)
func updateWavHeader(f *os.File, dataLen int64) error {
	// ChunkSize = 36 + Subchunk2Size
	chunkSize := uint32(36 + dataLen)
	// Subchunk2Size = dataLen
	subChunk2Size := uint32(dataLen)

	// Seek to ChunkSize (offset 4) and write
	if _, err := f.Seek(4, 0); err != nil {
		return err
	}
	if err := binary.Write(f, binary.LittleEndian, chunkSize); err != nil {
		return err
	}
	// Seek to data subchunk size (offset 40) and write
	if _, err := f.Seek(40, 0); err != nil {
		return err
	}
	if err := binary.Write(f, binary.LittleEndian, subChunk2Size); err != nil {
		return err
	}
	return nil
}

func main() {
	// Set up interrupt handling so we can finalize WAV header cleanly.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	conn, err := grpc.Dial("localhost:50051", grpc.WithInsecure())
	if err != nil {
		log.Fatalf("Failed to dial server: %v", err)
	}
	defer conn.Close()
	log.Println("Connected to gRPC server at localhost:50051")

	audioClient := pb.NewAudioServiceClient(conn)
	eventClient := pb.NewEventServiceClient(conn)

	// event stream: set up a simple goroutine to send CLI events and receive
	eventCh := make(chan *pb.Event)
	go func() {
		stream, err := eventClient.StreamEvents(context.Background())
		if err != nil {
			log.Printf("Event stream start error: %v", err)
			return
		}
		log.Println("Event stream started")
		defer stream.CloseSend()

		// sender
		go func() {
			for ev := range eventCh {
				if err := stream.Send(ev); err != nil {
					log.Printf("Event send error: %v", err)
					return
				}
			}
		}()

		// receiver
		for {
			ev, err := stream.Recv()
			if err == io.EOF {
				log.Println("Event stream EOF")
				return
			}
			if err != nil {
				log.Printf("Event recv error: %v", err)
				return
			}
			log.Printf("[SERVER EVENT] %s: %s", ev.Type, ev.Data)
		}
	}()

	// Audio streaming: bidi stream
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		stream, err := audioClient.StreamAudio(context.Background())
		if err != nil {
			log.Printf("Audio stream start error: %v", err)
			return
		}
		log.Println("Audio stream started")
		defer stream.CloseSend()

		// Create/open output wav and write placeholder header
		outFile, err := os.Create("output.wav")
		if err != nil {
			log.Printf("Failed to create output.wav: %v", err)
			return
		}
		defer outFile.Close()

		if err := writeWavHeaderPlaceholder(outFile); err != nil {
			log.Printf("Failed write wav header placeholder: %v", err)
			return
		}

		// We'll keep track of how many bytes written for data subchunk
		var bytesWritten int64 = 0

		// Sender goroutine: repeatedly send beep chunks
		sendDone := make(chan struct{})
		go func() {
			// duration per chunk in seconds
			duration := float64(chunk) / float64(rate) // 1024/16000 = 0.064s
			for {
				beep := generateBeep(duration) // length chunk
				payload := int16SliceToBytes(beep)
				if err := stream.Send(&pb.AudioChunk{
					Data:       payload,
					SampleRate: int32(rate),
					Channels:   int32(channels),
				}); err != nil {
					log.Printf("Audio send error: %v", err)
					close(sendDone)
					return
				}
				// Pace the sends to roughly real-time
				time.Sleep(time.Duration(float64(len(beep)) / float64(rate) * float64(time.Second)))
			}
		}()

		// Receiver loop: write incoming audio to wav file
		for {
			resp, err := stream.Recv()
			if err == io.EOF {
				log.Println("Audio stream EOF from server")
				break
			}
			if err != nil {
				log.Printf("Audio recv error: %v", err)
				break
			}
			// write bytes to file
			n, werr := outFile.Write(resp.Data)
			if werr != nil {
				log.Printf("Write to wav error: %v", werr)
				break
			}
			bytesWritten += int64(n)
		}

		// Stop sender goroutine (it will exit on next send error)
		// Close sendDone gracefully (not strictly required)
		// close(sendDone)

		// Update WAV header with actual sizes
		if err := updateWavHeader(outFile, bytesWritten); err != nil {
			log.Printf("Failed to update wav header: %v", err)
			return
		}
		log.Printf("WAV file closed, bytes written: %d", bytesWritten)
	}()

	// CLI loop to send events
	go func() {
		for {
			var cmd string
			fmt.Print("CLIENT CLI EVENT> ")
			_, err := fmt.Scanln(&cmd)
			if err != nil {
				// handle EOF or other errors
				if err == io.EOF {
					close(eventCh)
					return
				}
				log.Printf("Scanln error: %v", err)
				continue
			}
			eventCh <- &pb.Event{Type: cmd, Data: "From client CLI"}
		}
	}()

	// Wait for interrupt or streams to finish
	select {
	case <-sigCh:
		log.Println("Interrupt received: shutting down")
		// give some time for goroutines to exit, then finalize wav header if possible
	case <-time.After(24 * time.Hour):
		// safety timeout (practically won't trigger)
	}

	// wait for audio goroutine to finish cleaning up
	wg.Wait()
	log.Println("Client shutting down")
}
