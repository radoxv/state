// Binary framing helpers (WFJ1 journal records and WFS1 workflow snapshots)
// reusing codec.Writer and codec.Reader (little-endian, bounded).
module workflow

import base.errors
import codec
import memory

// Binary layout constants for WFJ1 records and WFS1 snapshots.
pub const workflow_record_magic = [u8(`W`), `F`, `J`, `1`]!
pub const workflow_snapshot_magic = [u8(`W`), `F`, `S`, `1`]!
pub const workflow_format_version = u16(1)

fn workflow_codec_limits(cfg RunConfig) !codec.Limits {
	total_elems_a := memory.checked_add_u64(u64(cfg.max_steps), u64(cfg.max_timers)) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'workflow element limit overflow')
	}
	total_elems_b := memory.checked_add_u64(total_elems_a, u64(cfg.max_compensations)) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'workflow element limit overflow')
	}
	total_elems := memory.checked_add_u64(total_elems_b, 64) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'workflow element limit overflow')
	}
	if total_elems > u64(max_int) {
		return errors.new_literal(err_overflow, .invalid_input, 'workflow element limit exceeds int')
	}
	return codec.Limits{
		max_frame_bytes:   cfg.journal.max_record_bytes
		max_nesting_depth: 8
		max_elements:      int(total_elems)
		max_string_bytes:  u64(cfg.max_id_bytes)
	}
}

fn map_codec_err(err IError) IError {
	code := errors.code_of(err)
	errors.destroy_error(err)
	if code == codec.err_buffer_too_small || code == codec.err_limit_exceeded {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'workflow binary limit exceeded')
	}
	return errors.new_literal(err_corrupt_history, .corrupt, 'corrupt workflow binary record')
}
