# sequencer
create digestible exectuable sequences
## what for?
virtually any code that needs to be executed in a sequence: skills, visuals, dialogue, etc.
## why not just write raw code
sequencer allows plugins (aka modules or functions) as a layer of abstraction for the sequence, allowing you to avoid redundancies in the codebase.

most visuals and skills follow a similar schema: play an animation, run a hitbox and deal damage. maybe store persistent data for the next cast. because sequencer simply runs function arrays, these pieces of logic could be simplified into single function calls. sequencer also allows you to cancel the sequence at any point after casting and lets you hook destructor functions to it.

### example:

```luau

const sequencer = require("@sequencer");

function hitbox(cfg)
    const t = sequencer.run_sequence_async(cfg.on_hit);
    -- logic
    sequencer.join(t)
end


const sequence = {
    play_animation(animation,{
        ended = print
    }),
    hitbox({
        range = 5,
        on_hit = { -- would provide (env,target)
            print,
            damage(10) -- would accept (env,target)
        }
    }),
}

const success, error_msg = sequencer.run_sequence(sequence)


```