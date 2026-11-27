package service

import (
	"context"
	"fmt"
	"log"
	"os/exec"
	"strings"
)

const (
	defaultVideoCodec      = "avc"
	defaultAudioCodec      = "aac"
	defaultFramerate       = 24
	defaultSegmentDuration = 3
)

// DefaultGPACBinary is the executable used when no override is configured.
const DefaultGPACBinary = "gpac"

type CommandConfig struct {
	DefaultVideoProfiles []VideoProfile
	DefaultAudioProfiles []AudioProfile
}

func NewDefaultCommandConfig() *CommandConfig {
	return &CommandConfig{
		//nolint:gomnd // values are self explanatory
		DefaultVideoProfiles: []VideoProfile{
			{
				Codec:          defaultVideoCodec,
				Bitrate:        500,
				MaxKeyInterval: defaultSegmentDuration * defaultFramerate,
				Framerate:      defaultFramerate,
				Width:          640,
				Height:         360,
			},
			{
				Codec:          defaultVideoCodec,
				Bitrate:        800,
				MaxKeyInterval: defaultSegmentDuration * defaultFramerate,
				Framerate:      defaultFramerate,
				Width:          842,
				Height:         480,
			},
			{
				Codec:          defaultVideoCodec,
				Bitrate:        1200,
				MaxKeyInterval: defaultSegmentDuration * defaultFramerate,
				Framerate:      defaultFramerate,
				Width:          1280,
				Height:         720,
			},
			{
				Codec:          defaultVideoCodec,
				Bitrate:        2500,
				MaxKeyInterval: defaultSegmentDuration * defaultFramerate,
				Framerate:      defaultFramerate,
				Width:          1920,
				Height:         1080,
			},
		},
		//nolint:gomnd // values are self explanatory
		DefaultAudioProfiles: []AudioProfile{
			{
				Codec:   defaultAudioCodec,
				Bitrate: 64,
			},
		},
	}
}

type GPACCommandBuilder struct {
	config *CommandConfig
	binary string
}

func NewGPACCommandBuilder(config *CommandConfig) *GPACCommandBuilder {
	return &GPACCommandBuilder{config: config, binary: DefaultGPACBinary}
}

// WithBinary overrides the packager executable. It is mainly useful to point
// the pipeline at a different gpac build (or a fake one in tests).
func (b *GPACCommandBuilder) WithBinary(binary string) *GPACCommandBuilder {
	if binary != "" {
		b.binary = binary
	}

	return b
}

func (b *GPACCommandBuilder) Build(id, address, output string, input Input) *GPACCommand {
	if len(input.VideoProfiles) == 0 {
		input.VideoProfiles = b.config.DefaultVideoProfiles
	}

	if len(input.AudioProfiles) == 0 {
		input.AudioProfiles = b.config.DefaultAudioProfiles
	}

	return &GPACCommand{
		ID:      id,
		Address: address,
		Output:  output,
		Input:   input,
		Binary:  b.binary,
		RunnerContext: func(ctx context.Context, program string, args []string) error {
			// CommandContext kills the packager when the context is canceled,
			// which is what stops it from writing the output directory after a
			// deletion or a worker shutdown.
			cmd := exec.CommandContext(ctx, program, args...)

			return cmd.Run()
		},
	}
}

// GPACCommand describes a single gpac packaging invocation.
type GPACCommand struct {
	ID      string
	Address string
	Output  string
	Input   Input
	// Binary is the packager executable. When empty, DefaultGPACBinary is used.
	Binary string
	// Runner executes the packager without a context. It is used by Execute.
	Runner func(program string, args []string) error
	// RunnerContext executes the packager bound to a context. It is used by
	// ExecuteContext and takes precedence over Runner when set.
	RunnerContext func(ctx context.Context, program string, args []string) error
}

// Execute runs the packager without a context.
func (g *GPACCommand) Execute() error {
	return g.run(context.Background(), false)
}

// ExecuteContext runs the packager bound to the given context, so that
// canceling the context stops it.
func (g *GPACCommand) ExecuteContext(ctx context.Context) error {
	return g.run(ctx, true)
}

func (g *GPACCommand) run(ctx context.Context, useContext bool) error {
	args := g.args()

	log.Printf("Executing gpac command: %s", strings.Join(args, " "))

	binary := g.Binary
	if binary == "" {
		binary = DefaultGPACBinary
	}

	if useContext && g.RunnerContext != nil {
		return g.RunnerContext(ctx, binary, args)
	}

	if g.Runner != nil {
		return g.Runner(binary, args)
	}

	if g.RunnerContext != nil {
		return g.RunnerContext(ctx, binary, args)
	}

	cmd := exec.CommandContext(ctx, binary, args...)

	return cmd.Run()
}

func (g *GPACCommand) args() []string {
	args := []string{"-i", fmt.Sprintf("%s/%s", g.Address, g.ID)}

	for i, v := range g.Input.VideoProfiles {
		bitrate := fmt.Sprintf("b=%dk", v.Bitrate)
		profileFlag := "@@"

		if i == 0 {
			profileFlag = "@"
		}

		args = append(args, profileFlag, fmt.Sprintf("c=avc:%s", bitrate))
	}

	for _, a := range g.Input.AudioProfiles {
		args = append(args, "@@", fmt.Sprintf("c=aac:b=%dk", a.Bitrate))
	}

	// connect filters
	args = append(args, "@")
	totalChannels := len(g.Input.VideoProfiles) + len(g.Input.AudioProfiles)

	for i := 1; i < totalChannels; i++ {
		args = append(args, fmt.Sprintf("@%d", i))
	}

	args = append(args, "-o", fmt.Sprintf("%s/%s/index.m3u8:segdur=%d:dmode=dynamic:profile=live:muxtype=ts", g.Output, g.ID, defaultSegmentDuration))

	return args
}

func NewGPACCommand(id, address, output string, input Input) *GPACCommand {
	runner := func(program string, args []string) error {
		cmd := exec.Command(program, args...)

		return cmd.Run()
	}

	return &GPACCommand{
		ID:      id,
		Address: address,
		Output:  output,
		Input:   input,
		Runner:  runner,
	}
}
