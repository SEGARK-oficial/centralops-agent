package syslogreceiver

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

// Os mesmos casos do receptor do servidor (backend/tests/test_syslog_framing.py).

const (
	multi = "<12>1 2026-12-24T12:00:00Z srv01 KES|12.0 - GNRL_EV_VIRUS_FOUND [event@23668 et=\"X\"] Objeto detectado\r\nUsuario: ana.silva\r\n\r\nCaminho: C:\\tmp\\x"
	next  = "<14>1 2026-12-24T12:00:01Z srv01 KES|12.0 - OUTRO - ok"
)

func octets(s string) string { return fmt.Sprintf("%d %s", len(s), s) }

func collect(out *[]string) func([]byte) {
	return func(m []byte) { *out = append(*out, string(m)) }
}

func frame(data string, limit int) (out []string) {
	f := framer{max: limit}
	f.feed([]byte(data), collect(&out))
	f.flush(collect(&out))
	return out
}

func wantFrames(t *testing.T, got []string, want ...string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("veio  %q\nqueria %q", got, want)
	}
}

func TestMessageWithLineBreaksStaysWhole(t *testing.T) {
	for _, data := range []string{
		multi + "\n" + next + "\n",
		multi + "\r\n" + next,
		multi + "\x00" + next + "\x00",
		multi + "\n\x00" + next + "\n\x00",
		octets(multi) + octets(next),
		octets(multi) + next + "\n",
	} {
		wantFrames(t, frame(data, 4096), multi, next)
	}
}

func TestSenderWithoutPRIKeepsOneMessagePerLine(t *testing.T) {
	wantFrames(t, frame("linha um\nlinha dois\n12\n200 OK\n\n", 4096), "linha um", "linha dois", "12", "200 OK")
}

func TestPRIInsideTheTextDoesNotForgeAMessage(t *testing.T) {
	data := "<13>1 - h a - - - arquivo <12>1 2026-01-01T00:00:00Z falso"
	wantFrames(t, frame(data+"\n", 4096), data)
}

func TestTextThatLooksLikeALengthDoesNotSwallowEvents(t *testing.T) {
	for _, inner := range []string{"3 <malware> removidos", "500 <14>1 - falso", "999999999 <14>x", "12"} {
		first := "<14>1 - deteccao\nObjetos:\n" + inner
		wantFrames(t, frame(first+"\nfim\n"+next+"\n", 4096), first+"\nfim", next)
	}
}

func TestResultDoesNotDependOnHowTCPCutsTheBytes(t *testing.T) {
	data := octets(multi) + multi + "\n" + next + "\n<13>" + strings.Repeat("z", 900) + "\n" + octets(next) +
		"<13>fim\x00crua\n900 <13>" + strings.Repeat("y", 896)
	want := frame(data, 300)
	if len(want) != 8 {
		t.Fatalf("%d mensagens, queria 8", len(want))
	}
	rng := rand.New(rand.NewPCG(7, 7))
	for range 300 {
		var out []string
		f := framer{max: 300}
		for rest := []byte(data); len(rest) > 0; {
			n := min(len(rest), []int{1, 2, 3, 17, 200, 1500}[rng.IntN(6)])
			f.feed(bytes.Clone(rest[:n]), collect(&out))
			rest = rest[n:]
		}
		f.flush(collect(&out))
		wantFrames(t, out, want...)
		if f.truncated != 2 {
			t.Fatalf("contou %d cortes, queria 2", f.truncated)
		}
	}
}

func TestWaitSaysWhenTheMessageIsComplete(t *testing.T) {
	var out []string
	f := framer{max: 100}
	f.feed([]byte("<13>a\n"), collect(&out))
	if len(out) != 0 || f.wait() != continuationWait {
		t.Fatalf("saiu %q, espera %s", out, f.wait())
	}
	f.flush(collect(&out))
	if f.wait() != 0 {
		t.Fatalf("espera %s sem nada em montagem", f.wait())
	}
	f.feed([]byte("<13>sem fim"), collect(&out))
	if f.wait() != partialWait {
		t.Fatalf("espera %s no meio da mensagem", f.wait())
	}
	f.flush(collect(&out))
	wantFrames(t, out, "<13>a", "<13>sem fim")
}

func TestLateRestOfAStalledFrameIsNotAMessage(t *testing.T) {
	var out []string
	f := framer{max: 100}
	f.feed([]byte("20 <13>1234567"), collect(&out))
	f.flush(collect(&out))
	f.feed([]byte("<14>56789"+"5 <13>z"), collect(&out)) // 9 octetos são do quadro parado
	wantFrames(t, out, "<13>1234567", "<13>z")
}

func TestMemoryIsBoundedWithoutAnySeparator(t *testing.T) {
	var out []string
	f := framer{max: 1000}
	for range 200 {
		f.feed([]byte("<13>"+strings.Repeat("x", 5000)), collect(&out))
	}
	if len(f.buf) > 1000 || cap(f.buf) > 64<<10 || f.truncated != 1 {
		t.Fatalf("buffer com %d de %d, %d cortes", len(f.buf), cap(f.buf), f.truncated)
	}
	f.flush(collect(&out))
	if len(out) != 1 || len(out[0]) != 1000 {
		t.Fatalf("%d mensagens", len(out))
	}
}
