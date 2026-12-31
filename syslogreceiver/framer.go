package syslogreceiver

import (
	"bytes"
	"time"
)

// framer separa as mensagens syslog de uma conexão. É a mesma regra do receptor
// do servidor (backend/app/syslog/framing.py no CentralOps): a mesma fonte tem de
// render os mesmos eventos chegando direto ou pelo agente.
//
// Dois enquadramentos da RFC 6587: contagem de octetos ("<tamanho> <PRI>…") e
// separador (LF ou NUL). No segundo, linha sem <PRI> depois de uma mensagem que
// começou com <PRI> é continuação dela, porque descrição de evento tem quebra de
// linha. Conexão que começou sem tamanho fica assim até fechar: senão uma linha
// interna "500 <14>…" engoliria os eventos seguintes.
//
// O preço é só saber que a mensagem acabou quando a próxima começa. Por isso quem
// lê o socket chama flush depois de wait sem dados.
type framer struct {
	max       int
	truncated int // mensagens cortadas no teto

	buf        []byte
	mode       framing
	scan       int    // até onde já se procurou separador
	pending    []byte // começou com <PRI> e terminou em LF; nil = nada
	pendingCut bool
	need       int  // octetos do quadro atual que ainda interessam
	excess     int  // octetos do quadro atual acima do teto
	skip       int  // octetos a descartar antes do próximo quadro
	dropLine   bool // descartando o resto de uma linha acima do teto
}

type framing int

const (
	unknownFraming framing = iota
	octetCounting
	delimited
)

const (
	// continuationWait: silêncio depois do qual uma mensagem com LF está completa.
	continuationWait = time.Second
	// partialWait: silêncio tolerado no meio de uma mensagem sem terminador.
	partialWait = 30 * time.Second
)

// wait diz quanto silêncio esperar antes de flush. Zero = nada em montagem.
func (f *framer) wait() time.Duration {
	switch {
	case len(f.buf) > 0 || f.need > 0:
		return partialWait
	case f.pending != nil:
		return continuationWait
	}
	return 0
}

func (f *framer) feed(data []byte, emit func([]byte)) {
	f.buf = append(f.buf, data...)
	for len(f.buf) > 0 && f.step(emit) {
	}
}

// flush entrega o que está em montagem: silêncio na conexão ou fim dela.
func (f *framer) flush(emit func([]byte)) {
	if f.need > 0 {
		// O que faltou do quadro, se ainda vier, não é começo de mensagem.
		f.skip = f.need - len(f.buf) + f.excess
		f.need, f.excess = 0, 0
		emitMessage(emit, f.buf)
	} else if len(f.buf) > 0 {
		f.line(emit, f.buf, true)
	}
	f.buf, f.scan = f.buf[:0], 0
	f.emitPending(emit)
}

// step consome um pedaço do buffer. false = precisa de mais bytes.
func (f *framer) step(emit func([]byte)) bool {
	if f.skip > 0 {
		n := min(f.skip, len(f.buf))
		f.consume(n)
		f.skip -= n
		return true
	}
	if f.need > 0 {
		if len(f.buf) < f.need {
			return false
		}
		emitMessage(emit, f.buf[:f.need])
		f.consume(f.need)
		f.skip, f.need, f.excess = f.excess, 0, 0
		return true
	}
	if f.scan == 0 && !f.dropLine {
		if f.pending == nil {
			if n := len(f.buf) - len(bytes.TrimLeft(f.buf, "\r\n\t \x00")); n > 0 {
				f.consume(n)
				return true
			}
		}
		if f.mode != delimited {
			size, head, maybe := octetHeader(f.buf)
			if head > 0 {
				f.mode = octetCounting
				f.emitPending(emit)
				f.consume(head)
				f.need = min(size, f.max)
				f.excess = size - f.need
				if f.excess > 0 {
					f.truncated++
				}
				return true
			}
			if maybe {
				return false
			}
		}
	}
	end := bytes.IndexAny(f.buf[f.scan:], "\n\x00")
	if end < 0 {
		if f.dropLine {
			f.buf = f.buf[:0]
		} else if len(f.buf) > f.max {
			f.line(emit, f.buf, false)
			f.dropLine = true
			f.buf = f.buf[:0]
		}
		f.scan = len(f.buf)
		return false
	}
	end += f.scan
	ends := f.buf[end] == 0
	if !f.dropLine {
		f.line(emit, f.buf[:end], ends)
	} else if ends {
		f.emitPending(emit)
	}
	f.dropLine = false
	f.consume(end + 1)
	f.scan = 0
	return true
}

func (f *framer) consume(n int) {
	f.buf = f.buf[:copy(f.buf, f.buf[n:])]
}

func (f *framer) line(emit func([]byte), line []byte, ends bool) {
	cont := false
	switch {
	case hasPRI(line):
		if f.mode == unknownFraming {
			f.mode = delimited
		}
		f.emitPending(emit)
		f.pending = make([]byte, 0, len(line))
	case f.pending == nil:
		if len(line) > f.max {
			f.truncated++
			line = line[:f.max]
		}
		emitMessage(emit, line)
		return
	default:
		cont = true
	}
	size := len(line)
	if cont {
		size++
	}
	room := f.max - len(f.pending)
	if cont && room > 0 {
		f.pending = append(f.pending, '\n')
	}
	f.pending = append(f.pending, line[:min(len(line), max(0, f.max-len(f.pending)))]...)
	if size > room && !f.pendingCut {
		f.pendingCut = true
		f.truncated++
	}
	if ends {
		f.emitPending(emit)
	}
}

func (f *framer) emitPending(emit func([]byte)) {
	if f.pending != nil {
		emitMessage(emit, f.pending)
		f.pending, f.pendingCut = nil, false
	}
}

func emitMessage(emit func([]byte), message []byte) {
	message = bytes.TrimRight(message, "\r\n\x00")
	if len(bytes.Trim(message, " \t\r\n\v\f")) > 0 {
		emit(message)
	}
}

// hasPRI: "<" + 1 a 3 dígitos + ">".
func hasPRI(b []byte) bool {
	n, complete := matchPRI(b)
	return complete && n > 0
}

// matchPRI devolve o tamanho do <PRI> no começo de b. Com b curto demais para
// decidir, devolve len(b) e false; sem chance de ser <PRI>, devolve 0 e false.
func matchPRI(b []byte) (n int, complete bool) {
	if len(b) == 0 {
		return 0, false
	}
	if b[0] != '<' {
		return 0, false
	}
	digits := 0
	for i := 1; i < len(b); i++ {
		switch c := b[i]; {
		case c >= '0' && c <= '9' && digits < 3:
			digits++
		case c == '>' && digits > 0:
			return i + 1, true
		default:
			return 0, false
		}
	}
	return len(b), false
}

// octetHeader lê "<tamanho> " seguido de <PRI>. head > 0: cabeçalho completo, com
// head bytes. maybe: ainda pode virar um cabeçalho quando chegar mais.
func octetHeader(b []byte) (size, head int, maybe bool) {
	i := 0
	for ; i < len(b) && b[i] >= '0' && b[i] <= '9'; i++ {
		if i == 9 || (i == 0 && b[i] == '0') {
			return 0, 0, false
		}
		size = size*10 + int(b[i]-'0')
	}
	switch {
	case i == 0:
		return 0, 0, false
	case i == len(b):
		return 0, 0, true
	case b[i] != ' ':
		return 0, 0, false
	case i+1 == len(b):
		return 0, 0, true
	}
	n, complete := matchPRI(b[i+1:])
	if complete {
		return size, i + 1, false
	}
	return 0, 0, n > 0
}
